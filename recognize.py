
import cv2
import numpy as np
from kafka import KafkaConsumer, KafkaProducer
from deepface import DeepFace
import config
import sqlite3
from datetime import datetime

# =========================
# Kafka Consumer
# =========================

topic_name = "send_image"

consumer = KafkaConsumer(
    topic_name,
    bootstrap_servers=[config.kafka_ip],
    auto_offset_reset='earliest',
    enable_auto_commit=True,
    fetch_max_bytes=9000000,
    fetch_max_wait_ms=10000,
)

# =========================
# Kafka Producer
# =========================

topic_name_out = "receive_result"

producer = KafkaProducer(
    bootstrap_servers=[config.kafka_ip],
    max_request_size=9000000,
)

# =========================
# SQLite Database
# =========================

conn = sqlite3.connect("attendance.db")

conn.execute("""
CREATE TABLE IF NOT EXISTS attendance(
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    student_name TEXT,
    room_id TEXT,
    timestamp TEXT
)
""")

print("Database Ready!")

# =========================
# Main Loop
# =========================

for message in consumer:

    try:

        # =====================================
        # Receive image from Kafka
        # =====================================

        stream = message.value

        stream = np.frombuffer(stream, dtype=np.uint8)

        image = cv2.imdecode(stream, cv2.IMREAD_COLOR)

        print("Recognizing...")

        # =====================================
        # Save temp image
        # =====================================

        cv2.imwrite("temp.jpg", image)

        # =====================================
        # DeepFace Recognition
        # =====================================

        result = DeepFace.find(
            img_path="temp.jpg",
            db_path="dataset",
            enforce_detection=False
        )

        name = "Unknown"

        if len(result) > 0 and len(result[0]) > 0:

            identity = result[0].iloc[0]['identity']

            name = identity.split("\\")[-2]

        # =====================================
        # Draw name on image
        # =====================================

        cv2.putText(
            image,
            name,
            (20, 40),
            cv2.FONT_HERSHEY_SIMPLEX,
            1,
            (0, 255, 0),
            2
        )

        print("Detected:", name)

        # =====================================
        # Save Attendance
        # =====================================

        current_time = str(datetime.now())

        conn.execute("""
        INSERT INTO attendance(student_name, room_id, timestamp)
        VALUES (?, ?, ?)
        """, (
            name,
            "Room101",
            current_time
        ))

        conn.commit()

        print("Attendance Saved!")

        # =====================================
        # Save processed image
        # =====================================

        cv2.imwrite("PROCESSED.png", image)

        # =====================================
        # Send processed image back
        # =====================================

        ret, buffer = cv2.imencode('.jpg', image)

        producer.send(topic_name_out, buffer.tobytes())

        producer.flush()

        print("Done!")

    except Exception as e:

        print("Error:", e)
