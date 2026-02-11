from kafka import KafkaProducer
import json
import time
import random

producer = KafkaProducer(
    bootstrap_servers=['localhost:9092'],
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)
"""
test_orders = [
    {"cid": 103, "pid": 107, "invoicenum": 1003, "quantity": 13, "review": 3},
]
"""
test_orders = [
    {
        "cid": random.randint(100, 200),
        "pid": random.randint(100, 200),
        "invoicenum": 1000 + i,
        "quantity": random.randint(1, 20),
        "review": random.randint(0, 5)
    }
    for i in range(20)
]

print("Sending messages to Kafka...")
for order in test_orders:
    producer.send('demo', value=order)
    print(f"Sent: {order}")
    time.sleep(1)

producer.flush()
producer.close()
print("All messages sent!")