"""
Measure end-to-end Kafka-flink-kafka latency 

"""

import argparse, csv, json, os, sys, time, uuid
from confluent_kafka import Consumer, Producer

def parse_args():
    parser = argparse.ArgumentParser(description="Measure end-to-end Kafka-flink-kafka latency")
    parser.add_argument("--kafka-bootstrap-servers", default="localhost:9094", help="Kafka bootstrap servers")
    parser.add_argument("--topic", default="aq-anomalies", help="Kafka output topic")
    parser.add_argument("--output", default=None, help="Output CSV file")
    parser.add_argument("--run-id", type=int, default=0, help="Record messages belonging to producer run")
    parser.add_argument("--timeout", type=int, default=30, help="Timeout in seconds to wait for messages")
    parser.add_argument("--expected_cnt", type =int, default=0, help="Expected number of messages to receive")
    return parser.parse_args()

def main():
    args = parse_args()

    group_id = f"measure-latency-{uuid.uuid4().hex}"

    if args.output is None:
        timestamp = time.strftime("%Y%m%d-%H%M%S")
        args.output = f"latency_{timestamp}.csv"
    output_dir = os.path.dirname(args.output)
    if output_dir and not os.path.exists(output_dir):
        os.makedirs(output_dir)

    consumer = Consumer({
        "bootstrap.servers": args.kafka_bootstrap_servers,
        "group.id": group_id,
        "auto.offset.reset": "latest",
        "enable.auto.commit": False
    })

    print(f"Subscribing to topic {args.topic} with group id {group_id}")
    if args.run_id > 0:
        print(f"Filtering messages for producer run {args.run_id}") 
    else: 
        print(f"Not filtering messages by producer run id")


    print(f"Writing latency data to {args.output}")

    consumer.subscribe([args.topic], on_assign=lambda consumer, partitions: print(f"READY: Assigned partitions: {partitions}", flush=True))

    fields = ["sensor_id",  "seq", "run_id", "produce_ts_ms", "consume_ts_ms", "latency_ms"]
    received_cnt = 0
    error_cnt = 0
    last_msg_time = time.time()

    with open(args.output, "w", newline="", buffering = 1024*1024) as csvfile:
        writer = csv.DictWriter(csvfile, fieldnames=fields)
        writer.writeheader()

        batch = []
        batch_size = 1000
        
        try:
            while True:
                msg = consumer.poll(0.5)
                receive_time = time.time()*1000
                if msg is None:
                    if time.time() - last_msg_time > args.timeout:
                        print(f"Timeout of {args.timeout} seconds reached. Stopping.")
                        break
                    continue

                if msg.error():
                    print(f"Error while consuming message: {msg.error()}")
                    error_cnt += 1
                    continue

                last_msg_time = time.time()
                try:
                    data = json.loads(msg.value())
                except (ValueError, TypeError) as e:
                    print(f"Error parsing message value: {e}")
                    error_cnt += 1
                    continue
                
                run_id = data.get("run_id", 0)
                if args.run_id > 0 and run_id != args.run_id:
                    continue
                
                try:
                    seq = int(data["seq"])
                    sensor_id = data["sensor_id"]
                    produce_ts_ms = float(data["produce_ts_ms"])
                    if produce_ts_ms <= 0:
                        raise ValueError(f"Invalid produce_ts_ms: {produce_ts_ms}")
                    latency_ms = receive_time - produce_ts_ms
                except (ValueError, TypeError, KeyError) as e:
                    print(f"Bad message: {e}")
                    error_cnt += 1
                    continue


                
                batch.append({
                    "sensor_id": sensor_id,
                    "seq": seq,
                    "run_id": run_id,
                    "produce_ts_ms": produce_ts_ms,
                    "consume_ts_ms": receive_time,
                    "latency_ms": latency_ms
                })
                received_cnt += 1

                if len(batch) >= batch_size:
                    writer.writerows(batch)
                    batch = []
                    csvfile.flush()
                
                if received_cnt % 1000 == 0:
                    print(f"Received {received_cnt} messages, {error_cnt} errors, last latency {latency_ms:.2f} ms")

                if args.expected_cnt > 0 and received_cnt >= args.expected_cnt:
                    print(f"Received expected {args.expected_cnt} messages. Stopping.")
                    break
                
        except KeyboardInterrupt:
            print("Keyboard interrupt received. Stopping.")

        finally:
            consumer.close()

        if batch:
            writer.writerows(batch)
            csvfile.flush()
            
    print(f"Finished. Received {received_cnt} messages, {error_cnt} errors. Latency data written to {args.output}")

if __name__ == "__main__":
    main()

                