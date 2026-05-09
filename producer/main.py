import os
import json
import time
import random
from datetime import datetime, timezone
from confluent_kafka import Producer
from faker import Faker

faker = Faker()

KAFKA_BROKER = os.environ.get("KAFKA_BROKER", "kafka:9092")
CONTENT_TOPIC = os.environ.get("CONTENT_TOPIC", "content-metadata")
USER_EVENTS_TOPIC = os.environ.get("USER_EVENTS_TOPIC", "user-events")

producer = Producer({'bootstrap.servers': KAFKA_BROKER})

def delivery_report(err, msg):
    if err is not None:
        print(f"Message delivery failed: {err}")

def generate_content_metadata():
    for _ in range(50):
        content_id = f"content_{random.randint(1, 100)}"
        if _ == 0: content_id = "content_456" # guaranteed from submission.json
        metadata = {
            "content_id": content_id,
            "category": faker.word(ext_word_list=['news', 'sports', 'entertainment', 'tech', 'lifestyle']),
            "author": faker.name(),
            "timestamp": int(datetime.now(timezone.utc).timestamp() * 1000)
        }
        producer.produce(CONTENT_TOPIC, key=content_id, value=json.dumps(metadata), callback=delivery_report)
    producer.flush()
    print("Content metadata produced.")

def generate_user_events():
    while True:
        user_id = f"user_{random.randint(1, 10)}"
        if random.random() < 0.1: user_id = "user_123" # guaranteed from submission.json
        
        content_id = f"content_{random.randint(1, 100)}"
        if random.random() < 0.1: content_id = "content_456"

        event_type = random.choice(['click', 'view', 'like', 'share'])
        dwell_time = random.randint(10, 300) if event_type in ['view', 'click'] else 0
        
        now_ms = int(datetime.now(timezone.utc).timestamp() * 1000)
        
        # 5% late events
        if random.random() < 0.05:
            delay_sec = random.randint(35, 90)
            now_ms -= delay_sec * 1000
            print(f"Producing LATE event by {delay_sec}s")

        event = {
            "user_id": user_id,
            "content_id": content_id,
            "event_type": event_type,
            "dwell_time": dwell_time,
            "timestamp": now_ms
        }
        
        producer.produce(USER_EVENTS_TOPIC, key=user_id, value=json.dumps(event), callback=delivery_report)
        producer.poll(0)
        
        time.sleep(random.uniform(0.1, 0.5))

if __name__ == "__main__":
    time.sleep(10) # Wait for Kafka to be ready
    generate_content_metadata()
    print("Starting user events stream...")
    generate_user_events()
