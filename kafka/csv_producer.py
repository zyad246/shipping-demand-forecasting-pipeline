import json
import time
import pandas as pd
from kafka import KafkaProducer

CSV_PATH = "../tests/data/orders_sample.csv"


producer = KafkaProducer(
    bootstrap_servers='172.17.0.1:9092',
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)

df = pd.read_csv(CSV_PATH)

print("📤 Starting CSV Kafka producer...")
for _, row in df.iterrows():
    data = row.to_dict()
    producer.send("raw-orders", value=data)
    print("✅ Sent:", data)
    time.sleep(0.5)  # simulate streaming delay

producer.flush()
producer.close()
print("✅ CSV Producer finished.")
