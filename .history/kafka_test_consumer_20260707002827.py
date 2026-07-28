from kafka import KafkaConsumer
import json

consumer = KafkaConsumer('ecommerce-clicks',
                         bootstrap_servers=['127.0.0.1:9092'],
                         auto_offset_reset='earliest',
                         enable_auto_commit=False,
                         consumer_timeout_ms=5000)

for msg in consumer:
    print(msg.value)

print('done')
