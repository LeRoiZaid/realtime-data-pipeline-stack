from kafka import KafkaProducer
import json
import random
import time
from datetime import datetime

print("="*60)
print("🚀 KAFKA PRODUCER STARTED")
print("="*60)

# Connect to Kafka
producer = KafkaProducer(
    bootstrap_servers='kafka:9092',
    value_serializer=lambda v: json.dumps(v).encode('utf-8'),
    max_block_ms=5000
)

# Sample data
users = ['Ahmed', 'Mohamed', 'Sara', 'Fatma', 'Ali', 'Nada', 'Omar', 'Laila']
actions = ['view_product', 'add_to_cart', 'purchase', 'like', 'share', 'review']
products = ['Laptop_Dell', 'iPhone_14', 'Samsung_TV', 'Headphones_Sony', 'Mouse_Logitech', 'Keyboard_Mechanical']
categories = ['Electronics', 'Clothing', 'Books', 'Sports']

message_count = 0

def generate_message():
    global message_count
    message_count += 1
    
    return {
        'message_id': message_count,
        'user': random.choice(users),
        'action': random.choice(actions),
        'product': random.choice(products),
        'category': random.choice(categories),
        'price': round(random.uniform(10, 1500), 2),
        'quantity': random.randint(1, 5),
        'timestamp': datetime.now().isoformat(),
        'session_id': f"session_{random.randint(1000, 9999)}"
    }

try:
    while True:
        message = generate_message()
        future = producer.send('user_activity', value=message)
        producer.flush()
        
        print(f"✅ [{message_count}] Sent: {message['user']} | {message['action']} | {message['product']} | ${message['price']}")
        time.sleep(2)  # Send message every 2 seconds
        
except KeyboardInterrupt:
    print(f"\n⏹️ Producer stopped. Total messages sent: {message_count}")
    producer.close()
except Exception as e:
    print(f"❌ Error: {e}")
    producer.close()