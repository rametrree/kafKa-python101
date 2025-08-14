import json
import base64
import io
import numpy as np
from PIL import Image

from kafka import KafkaConsumer, KafkaProducer
import tensorflow as tf

# --- 1. ตั้งค่า Kafka (เหมือนเดิม) ---
IMAGE_REQUESTS_TOPIC = "image_requests"
CLASSIFICATION_RESULTS_TOPIC = "classification_results"

# ใส่ค่าคอนฟิกที่ถูกต้องสำหรับ Consumer
consumer = KafkaConsumer(
    IMAGE_REQUESTS_TOPIC,
    bootstrap_servers='localhost:9092',
    auto_offset_reset='earliest',
    # ตั้งชื่อทีม (group_id) ให้กับ consumer
    group_id='image-processor-group-v1',
    value_deserializer=lambda v: json.loads(v.decode('utf-8'))
)

# ใส่ค่าคอนฟิกที่ถูกต้องสำหรับ Producer
producer = KafkaProducer(
    bootstrap_servers=['localhost:9092'],
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)


# --- 2. โหลดโมเดลของคุณเอง ---
try:
    MODEL_PATH = "saved_model"  # <-- ระบุ path ไปยังโฟลเดอร์ saved_model
    model = tf.keras.models.load_model(MODEL_PATH)
    print(f"Custom model loaded successfully from '{MODEL_PATH}'.")
except Exception as e:
    print(f"Error loading model: {e}")
    exit()

class_names = ['Bangkok Bank', '(Kasikorn bank', 'Krung Thai Bank', 'MAKE by Kasikorn Bank'] # <-- แก้ไขเป็นชื่อคลาสของคุณ

print("Processor service started. Waiting for image requests...")

for message in consumer:
    request_data = message.value
    request_id = request_data["request_id"]
    filename = request_data["filename"]
    print(f"Received request_id: {request_id} for file: {filename}")

    try:
        image_bytes = base64.b64decode(request_data["image_b64"])
        image = Image.open(io.BytesIO(image_bytes)).convert('RGB')
        
        IMAGE_SIZE = (224, 224)
        image = image.resize(IMAGE_SIZE)
        
        image_array = np.array(image)
        image_array = np.expand_dims(image_array, axis=0)
        
        processed_image = image_array.astype("float32") / 255.0

        predictions = model.predict(processed_image)
        
        predicted_index = np.argmax(predictions[0])
        predicted_label = class_names[predicted_index]
        probability = float(predictions[0][predicted_index])

        result_message = {
            "request_id": request_id,
            "filename": filename,
            "prediction": {
                "label": predicted_label,
                "probability": probability
            }
        }
        
        producer.send(CLASSIFICATION_RESULTS_TOPIC, value=result_message)
        producer.flush()
        print(f"Sent results for request_id: {request_id}")

    except Exception as e:
        print(f"Error processing request {request_id}: {e}")