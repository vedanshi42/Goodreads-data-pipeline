import json
import time
import random
from datetime import datetime
from kafka import KafkaProducer
from config import KAFKA_BOOTSTRAP_SERVERS, TOPIC_NAME

producer = KafkaProducer(
    bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
    value_serializer=lambda v: json.dumps(v).encode("utf-8")
)


def generate_event():
    return {
        "user_id": f"user_{random.randint(1, 100)}",
        "event_type": random.choice(["play", "pause", "stop"]),
        "content_id": f"movie_{random.randint(1, 50)}",
        "device": random.choice(["mobile", "tv", "tablet"]),
        "event_time": datetime.utcnow().isoformat()
    }


if __name__ == "__main__":
    while True:
        event = generate_event()
        producer.send(TOPIC_NAME, event)
        print("Sent:", event)
        time.sleep(2)
