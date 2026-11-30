from kafka import KafkaProducer
from datetime import datetime
import json
import time
import random

producer = KafkaProducer(
    bootstrap_servers=['localhost:9092'],
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)

while True:
    mensaje = {
        "sensor_id": f"S-0{random.randint(1, 4)}",
        "temperatura": round(random.uniform(15, 38), 1),
        "timestamp": datetime.now().isoformat(timespec="seconds")
    }
    producer.send('telemetria-bruta', value=mensaje)
    print(mensaje)
    time.sleep(1)