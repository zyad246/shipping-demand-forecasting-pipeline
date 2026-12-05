import json
import time
import pandas as pd
from kafka import KafkaProducer

PARQUET_PATH = "../tests/data/orders_snapshot.parquet"

producer = KafkaProducer(
    bootstrap_servers='localhost:9092',
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)

df = pd.read_parquet(PARQUET_PATH)

print("📤 Starting Parquet Kafka producer...")
for _, row in df.iterrows():
    data = row.to_dict()
    producer.send("raw-orders", value=data)
    print("✅ Sent:", data)
    time.sleep(0.5)  # simulate streaming delay

producer.flush()
producer.close()
print("✅ Parquet Producer finished.")
