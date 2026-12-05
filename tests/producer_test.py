from kafka import KafkaProducer
import json
import time

producer = KafkaProducer(
    bootstrap_servers='172.17.0.1:9092',
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)

topic = 'test-topic'

# Create the topic manually in Kafka UI or programmatically via admin client

print(f"Sending test messages to topic '{topic}'...")

for i in range(30):
    message = {"order_id": i, "status": "created", "timestamp": time.time()}
    producer.send(topic, message)
    print(f"> Sent: {message}")
    time.sleep(1)

producer.flush()
print("✅ Done sending test messages.")
