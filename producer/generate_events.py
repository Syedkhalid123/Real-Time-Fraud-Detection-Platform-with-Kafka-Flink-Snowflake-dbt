from confluent_kafka import Producer
import json
import random
import time
import uuid
from datetime import datetime, timezone

EC2_IP = "44.200.11.55"

conf = {
    "bootstrap.servers": f"{EC2_IP}:9092"
}

producer = Producer(conf)

def delivery_report(err, msg):
    if err:
        print("❌ Delivery failed:", err)
    else:
        print(f"✅ Delivered to {msg.topic()}")

print("🚀 Kafka Producer Started...")

USERS = ["U100", "U200", "U300","U400", "U500","U600", "U700", "U800", "U900", "U1000", "U1100", "U1200", "U1300", "U1400", "U1500"]
MERCHANTS = ["MART_1", "AMAZON", "FLIPKART", "UBER", "ZOMATO"]
PAYMENT_METHODS = ["UPI", "CARD", "NET_BANKING", "WALLET"]
DEVICES = ["android", "ios", "web"]
OS = ["android_13", "ios_17", "windows", "macos"]
COUNTRIES = ["IN", "US", "AE"]
CITIES = ["Bangalore", "Delhi", "Mumbai", "Dubai", "New York"]

while True:
    event = {
        "event_id": str(uuid.uuid4()),
        "session_id": str(uuid.uuid4()),
        "event_type": random.choice(["user_login", "transaction"]),
        "event_time": datetime.now(timezone.utc).isoformat(),

        "user_id": random.choice(USERS),
        "amount": random.choice([500, 1000, 5000, 20000, 75000]),
        "currency": "INR",

        "merchant_id": random.choice(MERCHANTS),
        "payment_method": random.choice(PAYMENT_METHODS),

        "device_type": random.choice(DEVICES),
        "os": random.choice(OS),

        "ip_address": f"192.168.{random.randint(1,255)}.{random.randint(1,255)}",
        "country": random.choice(COUNTRIES),
        "city": random.choice(CITIES),

        "source": random.choice(["mobile_app", "web_app"]),
        "schema_version": 1
    }

    producer.produce(
        topic="fraud-events",
        value=json.dumps(event),
        callback=delivery_report
    )

    producer.poll(0)
    time.sleep(2)
