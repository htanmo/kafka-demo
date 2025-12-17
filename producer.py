import json
import uuid

from confluent_kafka import Producer

producer_config = {
    'bootstrap.servers': 'localhost:9092',
}

producer = Producer(producer_config)

def delivery_report(err, msg):
    if err is not None:
        print(f"Message delivery failed: {err}")
    else:
        print(f"Message delivered to {msg.topic()} [{msg.partition()}] at offset {msg.offset()}")

order = {
    "order_id": str(uuid.uuid4()),
    "customer_id": "C12345",
    "items": [
        {"item_id": "I67890", "quantity": 2, "price": 19.99},
        {"item_id": "I54321", "quantity": 1, "price": 9.99}
    ],
    "total_amount": 49.97,
    "order_date": "2024-06-15T10:30:00Z"
}

value = json.dumps(order)
producer.produce(
    topic='orders',
    key=order['order_id'],
    value=value,
    callback=delivery_report
)

producer.flush()