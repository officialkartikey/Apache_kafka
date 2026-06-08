from confluent_kafka import Producer
import time
import json

TOPIC = "throughput-test"

conf = {
    "bootstrap.servers": "localhost:9092"
}

producer = Producer(conf)

def delivery_report(err, msg):
    if err:
        print(f"Delivery failed: {err}")

print(f"Producer started → sending to topic: {TOPIC}")

count = 0

while True:
    message = json.dumps({
        "id": count,
        "data": f"message-{count}",
        "timestamp": time.time()
    })

    producer.produce(
        TOPIC,
        value=message.encode("utf-8"),
        callback=delivery_report
    )

    producer.poll(0)
    count += 1

    if count % 1000 == 0:
        producer.flush()
        print(f"Sent {count} messages")