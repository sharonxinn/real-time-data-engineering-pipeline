import logging
from gevent import monkey
monkey.patch_all()

from cassandra.cluster import Cluster

logging.basicConfig(level=logging.INFO)

# Test Cassandra connection
print("Testing Cassandra connection...")
try:
    cluster = Cluster(['localhost'])
    session = cluster.connect()
    print("Connected to Cassandra!")
    session.execute("SELECT * FROM system.local")
    print("Cassandra query successful!")
    session.shutdown()
except Exception as e:
    print(f"Cassandra connection failed: {e}")

# Test Kafka connection
print("\nTesting Kafka connection...")
try:
    from kafka import KafkaProducer
    producer = KafkaProducer(bootstrap_servers=['localhost:9092'])
    print("Connected to Kafka!")
    producer.close()
except Exception as e:
    print(f"Kafka connection failed: {e}")

print("\nAll tests complete!")
