import json
from kafka import KafkaProducer

producer = KafkaProducer(
    bootstrap_servers=['localhost:9092'],
    value_serializer=lambda x: json.dumps(x).encode('utf-8')
)

test_data = [
    {"id": "550e8400-e29b-41d4-a716-446655440100", "first_name": "Alice", "last_name": "Anderson", "gender": "F", "address": "100 Oak Ave", "post_code": "10001", "email": "alice@test.com", "username": "alice100", "registered_date": "2024-01-01", "phone": "555-0100", "picture": "url1"},
    {"id": "550e8400-e29b-41d4-a716-446655440101", "first_name": "Bob", "last_name": "Brown", "gender": "M", "address": "200 Pine Rd", "post_code": "10002", "email": "bob@test.com", "username": "bob101", "registered_date": "2024-01-02", "phone": "555-0101", "picture": "url2"},
    {"id": "550e8400-e29b-41d4-a716-446655440102", "first_name": "Carol", "last_name": "Clark", "gender": "F", "address": "300 Maple Ln", "post_code": "10003", "email": "carol@test.com", "username": "carol102", "registered_date": "2024-01-03", "phone": "555-0102", "picture": "url3"},
    {"id": "550e8400-e29b-41d4-a716-446655440103", "first_name": "David", "last_name": "Davis", "gender": "M", "address": "400 Cedar Dr", "post_code": "10004", "email": "david@test.com", "username": "david103", "registered_date": "2024-01-04", "phone": "555-0103", "picture": "url4"},
    {"id": "550e8400-e29b-41d4-a716-446655440104", "first_name": "Emma", "last_name": "Evans", "gender": "F", "address": "500 Birch Ct", "post_code": "10005", "email": "emma@test.com", "username": "emma104", "registered_date": "2024-01-05", "phone": "555-0104", "picture": "url5"},
]

print("Sending test messages to Kafka...")
for i, data in enumerate(test_data):
    future = producer.send('users_created', value=data)
    result = future.get(timeout=10)
    print(f"[{i+1}] Sent: {data['first_name']} {data['last_name']}")

print("All messages sent!")
producer.close()
