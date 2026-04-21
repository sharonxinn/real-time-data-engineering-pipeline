import logging
import json
from uuid import UUID
from gevent import monkey
monkey.patch_all()

from cassandra.cluster import Cluster
from kafka import KafkaConsumer
import time

logging.basicConfig(level=logging.INFO)

# Cassandra setup
print("Connecting to Cassandra...")
cluster = Cluster(['localhost'])
session = cluster.connect()

session.execute("""
    CREATE KEYSPACE IF NOT EXISTS spark_streams
    WITH replication = {'class': 'SimpleStrategy', 'replication_factor': '1'};
""")

session.execute("""
CREATE TABLE IF NOT EXISTS spark_streams.created_users (
    id UUID PRIMARY KEY,
    first_name TEXT,
    last_name TEXT,
    gender TEXT,
    address TEXT,
    post_code TEXT,
    email TEXT,
    username TEXT,
    registered_date TEXT,
    phone TEXT,
    picture TEXT);
""")

print("Keyspace and table created successfully!")

# Kafka consumer - simplified without consumer groups
print("Connecting to Kafka...")
from kafka import TopicPartition

consumer = KafkaConsumer(
    bootstrap_servers=['localhost:9092']
)

# Manually assign partitions without consumer groups
topic_partitions = [TopicPartition('users_created', 0)]
consumer.assign(topic_partitions)
consumer.seek_to_beginning(*topic_partitions)

print("Listening for messages from Kafka...")
message_count = 0

for message in consumer:
    try:
        # Deserialize JSON with error handling
        try:
            if isinstance(message.value, bytes):
                data = json.loads(message.value.decode('utf-8'))
            else:
                data = json.loads(message.value)
        except (json.JSONDecodeError, AttributeError, UnicodeDecodeError) as json_err:
            print(f"Skipping malformed message: {json_err}")
            continue
        
        print(f"Received: {data.get('first_name', 'Unknown')} {data.get('last_name', 'Unknown')}")
        
        session.execute("""
            INSERT INTO spark_streams.created_users
            (id, first_name, last_name, gender, address, post_code, email, username, registered_date, phone, picture)
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
        """, (
            UUID(data['id']),
            data['first_name'],
            data['last_name'],
            data['gender'],
            data['address'],
            data['post_code'],
            data['email'],
            data['username'],
            data['registered_date'],
            data['phone'],
            data['picture']
        ))
        
        message_count += 1
        print(f"[{message_count}] Inserted into Cassandra")
        
    except Exception as e:
        print(f"Error: {e}")

session.shutdown()
