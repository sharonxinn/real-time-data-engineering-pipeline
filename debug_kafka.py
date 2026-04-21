import json
from kafka import KafkaConsumer, TopicPartition

# Check if messages are in Kafka topic
consumer = KafkaConsumer(
    bootstrap_servers=['localhost:9092'],
    group_id='debug-group',
    auto_offset_reset='earliest',
    value_deserializer=lambda x: json.loads(x.decode('utf-8')) if x else None
)

# Subscribe to topic
consumer.subscribe(['users_created'])

print("Listening for messages in Kafka (5 messages max)...")
count = 0
for message in consumer:
    if message.value:
        print(f"[Message {count+1}] {message.value}")
        count += 1
    if count >= 5:
        break

print(f"Total messages found: {count}")
consumer.close()
