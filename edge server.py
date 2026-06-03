import cv2
import json
import base64
import sqlite3
import numpy as np
from datetime import datetime
from kafka import KafkaConsumer, KafkaProducer
from deepface import DeepFace

# --- CONFIGURATION ---
KAFKA_BROKER = '192.168.1.91:9092'
IMAGE_TOPIC = 'iot-images'
RESULT_TOPIC = 'iot-results'
ROOM_ID = 'Room_101'

# --- KAFKA SETUP ---
consumer = KafkaConsumer(
    IMAGE_TOPIC,
    bootstrap_servers=[KAFKA_BROKER],
    auto_offset_reset='latest',
    enable_auto_commit=True,
    value_deserializer=lambda m: json.loads(m.decode('utf-8')),
    fetch_max_bytes=9000000
)

producer = KafkaProducer(
    bootstrap_servers=[KAFKA_BROKER],
    value_serializer=lambda v: json.dumps(v).encode('utf-8'),
    max_request_size=9000000
)

# --- DATABASE SETUP ---
conn = sqlite3.connect("attendance.db", check_same_thread=False)
conn.execute("""
CREATE TABLE IF NOT EXISTS attendance(
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    student_name TEXT,
    room_id TEXT,
    timestamp TEXT
)
""")
print("[SERVER] Database and Kafka channels are ready!")

# --- MAIN XỬ LÝ ---
try:
    for message in consumer:
        try:
            payload = message.value
            device_id = payload.get('device_id')
            img_base64 = payload.get('image_data')
            
            print(f"\n[SERVER] Received frame from {device_id}. Processing...")

            # Decode Base64 string back to OpenCV image
            img_bytes = base64.b64decode(img_base64)
            np_arr = np.frombuffer(img_bytes, dtype=np.uint8)
            image = cv2.imdecode(np_arr, cv2.IMREAD_COLOR)

            cv2.imwrite("temp.jpg", image)

            # Face recognition using DeepFace
            result = DeepFace.find(
                img_path="temp.jpg",
                db_path="dataset",
                enforce_detection=False
            )

            name = "Unknown"
            if len(result) > 0 and not result[0].empty:
                identity = result[0].iloc[0]['identity']
                # Xử lý cắt chuỗi lấy tên thư mục (hỗ trợ cả Windows và Linux path)
                name = identity.replace("\\", "/").split("/")[-2]

            print(f"[SERVER] Identity identified: {name}")

            # Format timestamp strictly as requested by Lab guidelines: h:m:s d/m/y
            timestamp = datetime.now().strftime("%H:%M:%S %d/%m/%Y")

            # Save to IoT Platform local Database
            conn.execute("""
                INSERT INTO attendance(student_name, room_id, timestamp)
                VALUES (?, ?, ?)
            """, (name, ROOM_ID, timestamp))
            conn.commit()
            print("[SERVER] Attendance recorded successfully!")

            # Prepare response packet for the specific Raspberry Pi
            response_payload = {
                'device_id': device_id,
                'student_name': name,
                'timestamp': timestamp,
                'room_id': ROOM_ID
            }

            producer.send(RESULT_TOPIC, value=response_payload)
            producer.flush()
            print(f"[SERVER] Response dispatched back to {device_id}. Done!")

        except Exception as inner_e:
            print(f"[SERVER] Error processing frame: {inner_e}")

except KeyboardInterrupt:
    print("\n[SERVER] Shutting down Edge Server...")
finally:
    conn.close()
    consumer.close()
    producer.close()