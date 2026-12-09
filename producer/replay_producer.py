#!/usr/bin/env python3
"""
Kafka replay producer for historical PurpleAir readings.

Reads the cleaned CSV (already in time order) and sends each row to Kafka as
JSON at a fixed rate, as if the readings were arriving live.

- Key = sensor_id, so all readings from one sensor go to the same partition
  and stay in order. With only 9 sensors, Kafka's default hashing leaves some
  partitions empty, which caps Flink's useful parallelism; --spread-sensors
  spreads the sensors evenly over the partitions instead (each sensor still
  goes to exactly one partition, so order per sensor is unchanged).
- Each message gets `seq` (0, 1, 2, ... per sensor) so we can check for drops,
  and `produce_ts_ms` (send time) so we can measure latency.
- Message i is sent at start + i / rate, so small delays don't add up and the
  real rate stays on target.

Examples:
  python producer/replay_producer.py --file data/processed/readings.csv --preset medium
  python producer/replay_producer.py --file data/processed/readings.csv --rate 50 --limit 500
  python producer/replay_producer.py --file data/processed/readings.csv --limit 5 --dry-run
"""
import argparse
import csv
import json
import time

# Input rates (messages/second) for the experiments
PRESETS = {"low": 500, "medium": 2000, "high": 8000}


def parse_args(argv=None):
    p = argparse.ArgumentParser(description="Replay PurpleAir readings into Kafka.")
    p.add_argument("--file", required=True, help="Cleaned readings CSV")
    p.add_argument("--preset", choices=PRESETS, help="low=500, medium=2000, high=8000 msg/s")
    p.add_argument("--rate", type=float, default=100, help="Messages/sec (0 = as fast as possible)")
    p.add_argument("--limit", type=int, default=0, help="Stop after N messages (0 = whole file)")
    p.add_argument("--loop", action="store_true", help="Start the file again when it ends")
    p.add_argument("--advance-time-on-loop", action="store_true",
                   help="With --loop, move each repeat of the file one year later, so event time "
                        "keeps increasing (event-time windows would otherwise drop repeats as late)")
    p.add_argument("--topic", default="aq-readings")
    p.add_argument("--spread-sensors", type=int, metavar="N",
                   help="Spread sensors evenly over N partitions instead of hashing the key")
    p.add_argument("--bootstrap", default="localhost:9094")
    p.add_argument("--rate-log", help="CSV file to save how many messages went out each second")
    p.add_argument("--stats-out", help="JSON file to save the run summary")
    p.add_argument("--dry-run", action="store_true", help="Print messages instead of sending")
    args = p.parse_args(argv)
    if args.preset:
        args.rate = PRESETS[args.preset]
    return args


def read_rows(path):
    """Load the CSV into memory so file reading doesn't slow down sending."""
    with open(path, newline="") as f:
        return [{
            "sensor_id": r["sensor_id"],
            "event_time": r["event_time"],
            "pm25": float(r["pm25"]),
            "latitude": float(r["latitude"]) if r.get("latitude") else None,
            "longitude": float(r["longitude"]) if r.get("longitude") else None,
        } for r in csv.DictReader(f)]


def sensor_partitions(rows, n_partitions):
    """Give each sensor its own partition, spread evenly: {sensor_id: partition}."""
    sensors = sorted({row["sensor_id"] for row in rows})
    return {s: i % n_partitions for i, s in enumerate(sensors)}


def check_advance_time(rows):
    """Moving repeats by whole years keeps them in order only if the data spans under a year."""
    years = {row["event_time"][:4] for row in rows}
    if len(years) != 1:
        raise SystemExit("--advance-time-on-loop needs data from a single calendar year")


def make_messages(rows, limit=0, loop=False, advance_time=False):
    """Yield (key, message) pairs in file order, adding a per-sensor seq number.

    With advance_time, repeat k of the file has its event_time moved k years later
    (only the year digits change, so this costs almost nothing per message)."""
    seq = {}
    count = 0
    repeat = 0
    while True:
        for row in rows:
            if limit and count >= limit:
                return
            n = seq.get(row["sensor_id"], 0)
            seq[row["sensor_id"]] = n + 1
            msg = dict(row, seq=n)
            if advance_time and repeat:
                t = row["event_time"]
                msg["event_time"] = str(int(t[:4]) + repeat) + t[4:]
            yield row["sensor_id"], msg
            count += 1
        if not loop:
            return
        repeat += 1


def replay(messages, send, rate, run_id):
    """Send messages at `rate` msg/s. Returns (number sent, seconds taken, count per second)."""
    start = time.perf_counter()
    per_second = []
    sent = 0
    for key, msg in messages:
        if rate > 0:
            delay = start + sent / rate - time.perf_counter()
            if delay > 0:
                time.sleep(delay)
        msg["run_id"] = run_id
        msg["produce_ts_ms"] = int(time.time() * 1000)
        send(key, json.dumps(msg))
        sent += 1

        second = int(time.perf_counter() - start)
        while len(per_second) <= second:
            per_second.append(0)
        per_second[second] += 1
    return sent, time.perf_counter() - start, per_second


def main(argv=None):
    args = parse_args(argv)
    rows = read_rows(args.file)
    run_id = int(time.time() * 1000)        # lets verify_topic.py pick out this run
    errors = []
    partition_of = sensor_partitions(rows, args.spread_sensors) if args.spread_sensors else {}
    if args.advance_time_on_loop:
        check_advance_time(rows)

    if args.dry_run:
        producer = None

        def send(key, value):
            print(f"key={key} partition={partition_of.get(key, 'by key hash')} value={value}")
    else:
        from confluent_kafka import Producer
        producer = Producer({
            "bootstrap.servers": args.bootstrap,
            "enable.idempotence": True,     # retries can't duplicate or reorder messages
            "linger.ms": 5,
        })

        def on_delivery(err, _msg):
            if err:
                errors.append(err)

        def send(key, value):
            extra = {"partition": partition_of[key]} if partition_of else {}
            while True:
                try:
                    producer.produce(args.topic, key=key, value=value,
                                     on_delivery=on_delivery, **extra)
                    break
                except BufferError:         # local queue is full: wait for it to drain
                    producer.poll(0.05)
            producer.poll(0)

    print(f"Sending {args.file} to {args.topic} at {args.rate:g} msg/s (0 = max)")
    sent, elapsed, per_second = replay(
        make_messages(rows, args.limit, args.loop, args.advance_time_on_loop),
        send, args.rate, run_id)
    if producer:
        producer.flush(30)

    stats = {"run_id": run_id, "target_rate": args.rate, "sent": sent, "failed": len(errors),
             "seconds": round(elapsed, 2), "actual_rate": round(sent / elapsed, 1)}
    print(json.dumps(stats))
    if args.stats_out:
        with open(args.stats_out, "w") as f:
            json.dump(stats, f, indent=2)
    if args.rate_log:
        with open(args.rate_log, "w", newline="") as f:
            w = csv.writer(f)
            w.writerow(["second", "messages_sent", "target_rate"])
            w.writerows([i, n, args.rate] for i, n in enumerate(per_second))
    return stats


if __name__ == "__main__":
    main()
