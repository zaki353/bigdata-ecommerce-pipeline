import json
from kafka import KafkaProducer

producer = KafkaProducer(bootstrap_servers=['127.0.0.1:9092'],
                         value_serializer=lambda v: json.dumps(v).encode('utf-8'))

msg = {
    "timestamp": "2026-07-07 00:00:00",
    "user_id": 1,
    "product_id": 1,
    "product_name": "Prod",
    "category": "A",
    "price": 150000,
    "action": "click",
    "device": "web"
}

producer.send('ecommerce-clicks', msg)
producer.flush()
print('message sent')
