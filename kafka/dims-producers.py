import json
import pandas as pd
from kafka import KafkaProducer

# Configs
BOOTSTRAP_SERVERS = "localhost:9092"
BASE_PATH = "../tests/data/"
TOPICS = {
    "customers.csv": "customer-dim",
    "product_categories.csv": "product-dim",
    "destinations.csv": "destination-dim"
}

# Kafka producer instance
producer = KafkaProducer(
    bootstrap_servers=BOOTSTRAP_SERVERS,
    value_serializer=lambda v: json.dumps(v).encode("utf-8")
)

# Iterate over each CSV and send to corresponding topic
for filename, topic in TOPICS.items():
    csv_path = BASE_PATH + filename
    try:
        df = pd.read_csv(csv_path)
        print(f"📤 Sending {len(df)} records from {filename} to Kafka topic '{topic}'...")
        for record in df.to_dict(orient="records"):
            producer.send(topic, record)
            print("✅ Sent:", record)
    except FileNotFoundError:
        print(f"❌ File not found: {csv_path}")

producer.flush()
print("🚀 All records published.")
