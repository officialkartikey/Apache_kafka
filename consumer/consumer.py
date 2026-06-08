from confluent_kafka import Consumer
import time
import os
import csv

TOPIC = "throughput-test"
LOG_FILE = "logs/throughput.csv"

conf = {
    "bootstrap.servers": "localhost:9092",
    "group.id": f"throughput-group-{int(time.time())}",
    "auto.offset.reset": "earliest",
}

os.makedirs("logs", exist_ok=True)

with open(LOG_FILE, "w", newline="") as f:
    writer = csv.writer(f)
    writer.writerow([
        "timestamp",
        "messages_per_second",
        "total_messages"
    ])

consumer = Consumer(conf)
consumer.subscribe([TOPIC])

print(f"Consumer started → listening on topic: {TOPIC}")

count = 0
window_start = time.time()
window_count = 0

try:
    while True:
        msg = consumer.poll(1.0)

        if msg is None:
            continue

        if msg.error():
            print(f"Consumer error: {msg.error()}")
            continue

        count += 1
        window_count += 1

        now = time.time()
        elapsed = now - window_start

        if elapsed >= 1.0:
            throughput = window_count / elapsed

            print(
                f"[{time.strftime('%H:%M:%S')}] "
                f"Throughput: {throughput:.2f} msg/sec | "
                f"Total Messages: {count}"
            )

            with open(LOG_FILE, "a", newline="") as f:
                writer = csv.writer(f)
                writer.writerow([
                    time.strftime("%Y-%m-%d %H:%M:%S"),
                    round(throughput, 2),
                    count
                ])

            window_start = now
            window_count = 0

except KeyboardInterrupt:
    print("\nConsumer stopped.")

finally:
    consumer.close()