import json
import random
import time
from datetime import datetime
from kafka import KafkaProducer
from faker import Faker

fake = Faker()

# Kafka producer configuration
producer = KafkaProducer(
    bootstrap_servers=[
        "localhost:9092",
        "localhost:9093",
        "localhost:9094"
    ],
    value_serializer=lambda v: json.dumps(v).encode("utf-8")
)

TOPIC = "user_events"

EVENT_TYPES = [
    "product_view",
    "add_to_cart",
    "purchase"
]

PRODUCT_COUNT = 100
USER_COUNT = 1000


def generate_event():

    event = {
        "event_id": fake.uuid4(),
        "user_id": random.randint(1, USER_COUNT),
        "product_id": random.randint(1, PRODUCT_COUNT),
        "event_type": random.choice(EVENT_TYPES),
        "timestamp": datetime.utcnow().isoformat()
    }

    return event


def run_producer():

    print("Starting event generator...")

    while True:

        event = generate_event()

        producer.send(TOPIC, event)

        print("Sent event:", event)

        # control event rate
        time.sleep(0.1)


if __name__ == "__main__":
    run_producer()