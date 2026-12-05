import json
import random
import time
from datetime import datetime, timedelta
from kafka import KafkaProducer

# --- Configuration ---
TOPIC = "raw-orders"
BOOTSTRAP_SERVERS = "172.17.0.1:9092"

CUSTOMERS = [
    {"id": 1, "name": "ACME Corp", "region": "North", "segment": "Retail"},
    {"id": 2, "name": "Global Goods", "region": "South", "segment": "Wholesale"},
    {"id": 3, "name": "Techie Toys", "region": "East", "segment": "Retail"},
]

PRODUCT_CATEGORIES = [
    {"id": 10, "name": "Electronics", "parent": "Tech"},
    {"id": 11, "name": "Furniture", "parent": "Home"},
    {"id": 12, "name": "Clothing", "parent": "Apparel"},
]

DESTINATIONS = [
    {"id": 100, "country": "USA", "region": "West", "timezone": "PST"},
    {"id": 101, "country": "Germany", "region": "Europe", "timezone": "CET"},
    {"id": 102, "country": "Japan", "region": "Asia", "timezone": "JST"},
]

DATA_SOURCES = ["website", "mobile_app", "api_import"]

producer = KafkaProducer(bootstrap_servers=BOOTSTRAP_SERVERS)

def random_date_2020_2025():
    """Generate a random date within 2020 or 2025."""
    start = datetime(2020, 1, 1)
    end = datetime(2025, 12, 31)
    delta = end - start
    random_days = random.randint(0, delta.days)
    return start + timedelta(days=random_days)

def generate_good_order():
    order_date = random_date_2020_2025()
    now = datetime.utcnow()

    return {
        "order_id": random.randint(1000000, 9999999),
        "customer_id": random.choice(CUSTOMERS)["id"],
        "product_category_id": random.choice(PRODUCT_CATEGORIES)["id"],
        "destination_id": random.choice(DESTINATIONS)["id"],
        "date": order_date.strftime("%Y-%m-%d"),
        "quantity": round(random.uniform(1, 50), 2),
        "data_source": random.choice(DATA_SOURCES),
        "ingest_time": now.isoformat()
    }

def generate_bad_order():
    corruption_type = random.choice(["not_json", "partial_json", "invalid_types", "missing_keys"])

    if corruption_type == "not_json":
        return b"This is not JSON at all"

    elif corruption_type == "partial_json":
        return b'{"order_id": 12345, "quantity": 10.5'  # missing end bracket

    elif corruption_type == "invalid_types":
        obj = generate_good_order()
        obj["quantity"] = "fifty"  # wrong type
        return json.dumps(obj).encode("utf-8")

    elif corruption_type == "missing_keys":
        obj = generate_good_order()
        del obj["customer_id"]
        return json.dumps(obj).encode("utf-8")

def maybe_corrupt():
    return random.random() < 0.15  # 15% chance

if __name__ == "__main__":
    print("🚀 Starting order data production to Kafka topic:", TOPIC)

    while True:
        if maybe_corrupt():
            bad = generate_bad_order()
            producer.send(TOPIC, value=bad)
            print("⚠️  Sent BAD record:", bad)
        else:
            good = generate_good_order()
            producer.send(TOPIC, value=json.dumps(good).encode("utf-8"))
            print("✅ Sent:", good)

        time.sleep(5)  # Send 1 message per second
