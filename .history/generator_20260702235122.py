import json
import time
import random
from datetime import datetime
from faker import Faker
from kafka import KafkaProducer

# Inisialisasi Faker untuk membuat data palsu
fake = Faker()

# Konfigurasi Kafka Producer ke broker lokal yang berjalan di Docker
producer = KafkaProducer(
    bootstrap_servers=['localhost:9092'],
    api_version=(2, 5, 0),
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)

TOPIC_NAME = 'ecommerce-clicks'

# Daftar kategori dan produk buatan untuk simulasi
PRODUCTS = [
    {"product_id": 101, "product_name": "Laptop ASUS ROG", "category": "Electronics", "price": 15000000},
    {"product_id": 102, "product_name": "iPhone 15 Pro", "category": "Electronics", "price": 20000000},
    {"product_id": 103, "product_name": "Kemeja Flanel Uniqlo", "category": "Fashion", "price": 399000},
    {"product_id": 104, "product_name": "Sepatu Nike Air Jordan", "category": "Fashion", "price": 2500000},
    {"product_id": 105, "product_name": "Kopi Susu Gula Aren", "category": "F&B", "price": 25000},
    {"product_id": 106, "product_name": "Indomie Goreng 1 Dus", "category": "F&B", "price": 120000}
]

ACTIONS = ['click', 'add_to_cart', 'click', 'click', 'purchase'] # click dibuat lebih banyak agar realistis
DEVICES = ['mobile_android', 'mobile_ios', 'desktop_web']

print("Memulai pengiriman data clickstream ke Kafka... Tekan Ctrl+C untuk berhenti.")

try:
    while True:
        # Pilih produk, aksi, dan device secara acak
        product = random.choice(PRODUCTS)
        action = random.choice(ACTIONS)
        device = random.choice(DEVICES)
        
        # Buat struktur data clickstream JSON
        click_data = {
            "timestamp": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
            "user_id": random.randint(1000, 1050), # simulasi id user dari 1000 s/d 1050
            "product_id": product["product_id"],
            "product_name": product["product_name"],
            "category": product["category"],
            "price": product["price"],
            "action": action,
            "device": device
        }
        
        # Kirim data ke Kafka Topic
        producer.send(TOPIC_NAME, value=click_data)
        print(f"Terkirim: {click_data['timestamp']} | User {click_data['user_id']} -> {action} -> {click_data['product_name']}")
        
        # Beri jeda acak antara 0.5 sampai 1.5 detik per data agar menyerupai traffic asli
        time.sleep(random.uniform(0.5, 1.5))

except KeyboardInterrupt:
    print("\nPengiriman data dihentikan.")
finally:
    producer.close()