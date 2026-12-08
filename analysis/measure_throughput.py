

import argparse, csv, json, os, time
import urllib.request, urllib.error
from confluent_kafka import Consumer, TopicPartition



def parse_args():
    parser = argparse.ArgumentParser(
        description= "Measure Kafka throughput and Flink busy time"
    )

    parser.add_argument(
        "--kafka-bootstrap-servers",
        default="localhost:9094",
        help="Kafka bootstrap servers (default: localhost:9094)"
    )

    parser.add_argument(
        "--input-topic",
        default="aq-readings",
        help="Kafka input topic (default: aq-readings)"

    )

    parser.add_argument(
        "--output-topic",
        default="aq-anomalies",
        help="Kafka output topic (default: aq-anomalies)"
    )

    parser.add_argument(
        "--interval",
        default=1.0,
        type=float,
        help="Measurement interval in seconds (default: 1.0)"
    )

    parser.add_argument(
        "--duration",
        type=float,
        default=None, 
        help = "Stop after this many seconds (default: run until interrupted)"
    )

    parser.add_argument(
        "--output-file",
        default=None,
        help="CSV file to write measurements to (default: throughput_measurements_<time>.csv)"
    )

    parser.add_argument(
        "--job-id",
        default=None,
        help="Flink job ID to fetch busy time metrics (default: None)"
    )

    parser.add_argument(
        "--flink-rest-url",
        default="http://localhost:8081",
        help="Flink REST API URL (default: http://localhost:8081)"
    )   

    return parser.parse_args()


def get_partitions(consumer, topic):
    """All partitions of a topic, looked up once at startup."""
    metadata = consumer.list_topics(topic, timeout=10)
    topic_metadata = metadata.topics[topic]

    if topic_metadata.error is not None:
        raise Exception(f"Error fetching metadata for topic {topic}: {topic_metadata.error}")

    return [TopicPartition(topic, partition_id) for partition_id in sorted(topic_metadata.partitions)]


def get_last_offset(consumer, partitions):
    """Sum of the end offsets of the given partitions = messages written to the topic so far."""
    res = 0

    for tp in partitions:
        low, high = consumer.get_watermark_offsets(tp, timeout=10)
        res += high

    return res

def get_flink_busy_time(flink_rest_url, job_id):
    try:
        base_url = f"{flink_rest_url.rstrip('/')}/jobs/{job_id}"
        with urllib.request.urlopen(base_url, timeout=10) as response:
            vertices = json.loads(response.read()).get("vertices", [])
            busy_vals = []

            for vertex in vertices:
                vertex_id = vertex.get("id")

                metrics_url = (f"{flink_rest_url.rstrip('/')}/jobs/{job_id}/vertices/"
                               f"{vertex_id}/subtasks/metrics"
                               "?get=busyTimeMsPerSecond&agg=max" )
                with urllib.request.urlopen(metrics_url, timeout=10) as metrics_response:
                    metrics = json.loads(metrics_response.read())
                    for metric in metrics:
                        val = metric.get("max")
                        if val is not None:
                            busy_vals.append(float(val))

            return max(busy_vals) if busy_vals else None
    except (urllib.error.URLError, TimeoutError, ValueError, KeyError) as e:
        print(f"Error fetching Flink metrics: {e}")
        return None

def main():
    args = parse_args()

    if args.interval <= 0:
        raise ValueError("Interval must be a positive number.")

    if args.duration is not None and args.duration <= 0:
        raise ValueError("Duration must be a positive number.")

    if args.output_file is None:
        timestamp = time.strftime("%Y%m%d-%H%M%S")
        args.output_file = f"throughput_measurements_{timestamp}.csv"

    output_dir = os.path.dirname(args.output_file)
    if output_dir and not os.path.exists(output_dir):
        os.makedirs(output_dir)

    consumer = Consumer({
        'bootstrap.servers': args.kafka_bootstrap_servers,
        'group.id': f"throughput-measurement-{int(time.time())}",
        "enable.auto.commit": False
    })

    # get_watermark_offsets only works for partitions the consumer knows about, so assign them
    # all once here. Assigning doesn't read any messages.
    input_partitions = get_partitions(consumer, args.input_topic)
    output_partitions = get_partitions(consumer, args.output_topic)
    consumer.assign(input_partitions + output_partitions)
    # Assigning starts background fetching. With no new data each fetch waits up to
    # fetch.wait.max.ms (500 ms), and every offset query queues behind one: samples then take
    # ~3.5 s instead of ~15 ms. Pausing stops the fetching; offset queries still work.
    consumer.pause(input_partitions + output_partitions)

    print(f"Measuring throughput for input topic '{args.input_topic}' and output topic '{args.output_topic}' every {args.interval} seconds.")

    if args.job_id:
        print(f"Fetching Flink busy time from job ID: {args.job_id}")
    else:
        print("No Flink job ID provided; skipping busy time measurement.")

    print(f"Writing measurements to: {args.output_file}")

    fields = ["timestamp_ms", "timestamp", "input_throughput", "output_throughput", "flink_busy_time", "input_total_messages", "output_total_messages", "backlog"]

    prev_input_time = prev_output_time = prev_input_offset = prev_output_offset = None
    input_offset_start = None
    output_offset_start = None

    count = 0
    start_time = time.time()

    try:
        with open(args.output_file, mode = "w", newline = "", buffering = 1024*1024) as csvfile:
            writer = csv.DictWriter(csvfile, fieldnames=fields)
            writer.writeheader()

            print("Starting measurement. Press Ctrl+C to stop.")

            while True:
                sample_start_time = time.time()
                elapsed = sample_start_time - start_time

                if args.duration is not None and elapsed >= args.duration:
                    print(f"Duration of {args.duration} seconds reached. Stopping measurement.")
                    break

                input_query_start_time = time.time()
                input_total_messages = get_last_offset(consumer, input_partitions)
                input_query_end_time = time.time()
                output_query_start_time = time.time()
                output_total_messages = get_last_offset(consumer, output_partitions)
                output_query_end_time = time.time()

                # Each total is timestamped at the middle of its own query, so a slow query on one
                # topic doesn't distort the other topic's rate.
                input_time = (input_query_start_time + input_query_end_time) / 2
                output_time = (output_query_start_time + output_query_end_time) / 2

                if input_offset_start is None:
                    input_offset_start = input_total_messages
                if output_offset_start is None:
                    output_offset_start = output_total_messages
                timestamp = input_time

                # The first sample has nothing to compare with, so its rates are left blank.
                if prev_input_time is not None:
                    input_diff = input_time - prev_input_time
                    output_diff = output_time - prev_output_time
                    input_throughput = (input_total_messages - prev_input_offset) / input_diff if input_diff > 0 else ""
                    output_throughput = (output_total_messages - prev_output_offset) / output_diff if output_diff > 0 else ""
                else:
                    input_throughput = ""
                    output_throughput = ""
                backlog = (input_total_messages - input_offset_start) - (output_total_messages - output_offset_start)

                flink_busy_time = get_flink_busy_time(args.flink_rest_url, args.job_id) if args.job_id else None
                row = {
                    "timestamp_ms": int(timestamp * 1000),
                    "timestamp": time.strftime(
                        "%Y-%m-%d %H:%M:%S",
                        time.localtime(timestamp),
                    ),
                    "input_throughput": input_throughput,
                    "output_throughput": output_throughput,
                    "flink_busy_time": flink_busy_time if flink_busy_time is not None else "",
                    "input_total_messages": input_total_messages,
                    "output_total_messages": output_total_messages,
                    "backlog": backlog
                }

                writer.writerow(row)
                csvfile.flush()

                count += 1
                if count == 1:
                    print("READY", flush=True)   # first sample written; the experiment runner waits for this
                if input_throughput != "" and output_throughput != "":
                    print(f"[{count}] Time: {row['timestamp']}, Input Throughput: {input_throughput:.2f} msgs/sec, Output Throughput: {output_throughput:.2f} msgs/sec, Flink Busy Time: {flink_busy_time if flink_busy_time is not None else 'N/A'} ms/sec, Backlog: {backlog} messages")
                else:
                    print(f"[{count}] Time: {row['timestamp']}, Input Throughput: N/A, Output Throughput: N/A, Flink Busy Time: {flink_busy_time if flink_busy_time is not None else 'N/A'} ms/sec, Backlog: {backlog} messages")

                prev_input_time = input_time
                prev_output_time = output_time
                prev_input_offset = input_total_messages
                prev_output_offset = output_total_messages  

                sleep_time = args.interval - (time.time() - sample_start_time)
                if sleep_time > 0:
                    time.sleep(sleep_time)  

    except KeyboardInterrupt:
        print("Measurement interrupted by user. Exiting.")

    finally:
        consumer.close()
    print(f"Measurement completed. Total samples collected: {count}. Data written to {args.output_file}.")

if __name__ == "__main__":
    main()            
                