# results_viewer.py
import json
from kafka import KafkaConsumer

CLASSIFICATION_RESULTS_TOPIC = "classification_results"

# Consumer: ดักฟังผลลัพธ์
consumer = KafkaConsumer(
    CLASSIFICATION_RESULTS_TOPIC,
    bootstrap_servers='localhost:9092',
    auto_offset_reset='earliest', # เริ่มอ่านจาก message แรกสุด
    value_deserializer=lambda v: json.loads(v.decode('utf-8'))
)

print("Result Viewer started. Waiting for classification results...")

for message in consumer:
    result = message.value
    print(json.dumps(result, indent=2)) # แสดงผลแบบสวยงาม