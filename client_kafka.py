# client_kafka.py
import json
import base64
import uuid
from kafka import KafkaProducer

# --- 1. ตั้งค่า Producer ---
producer = KafkaProducer(
    bootstrap_servers=['localhost:9092'],
    # ตั้งค่าให้รองรับ message ขนาดใหญ่ (เผื่อรูปภาพมีขนาดใหญ่)
    max_request_size=15728640,
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)

IMAGE_REQUESTS_TOPIC = "image_requests"
IMAGE_PATH = "test.jpeg"  # <-- Change to your image file name

# --- 2. อ่านและแปลงรูปภาพ ---
try:
    with open(IMAGE_PATH, "rb") as image_file:
        # อ่านข้อมูล binary ของรูปภาพ
        image_bytes = image_file.read()
        # เข้ารหัสเป็น Base64 string
        image_b64 = base64.b64encode(image_bytes).decode('utf-8')
        print(f"Encoded '{IMAGE_PATH}' to Base64.")

    # --- 3. สร้าง Message และส่งไปยัง Kafka ---
    message = {
        "request_id": str(uuid.uuid4()),
        "filename": IMAGE_PATH,
        "image_b64": image_b64
    }

    producer.send(IMAGE_REQUESTS_TOPIC, value=message)
    producer.flush() # send message immediately
    
    print(f"Sent image request '{message['request_id']}' to topic '{IMAGE_REQUESTS_TOPIC}'.")

except FileNotFoundError:
    print(f"Error: The file '{IMAGE_PATH}' was not found.")
except Exception as e:
    print(f"An error occurred: {e}")