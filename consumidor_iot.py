from kafka import KafkaConsumer
from pymongo import MongoClient
from datetime import datetime
import json

sensores_info = {
    "S-01": {"ubicacion": "Invernadero Norte", "responsable": "Ana"},
    "S-02": {"ubicacion": "Invernadero Sur", "responsable": "Pedro"},
    "S-03": {"ubicacion": "Almacén Semillas", "responsable": "Laura"},
    "S-04": {"ubicacion": "Zona de Cuarentena", "responsable": "Marc"}
}

consumer = KafkaConsumer(
    'telemetria-iot',
    bootstrap_servers=['localhost:9092'],
    group_id='grupo-iot',
    auto_offset_reset='earliest',
    value_deserializer=lambda m: json.loads(m.decode('utf-8'))
)

coleccion = MongoClient('localhost', 27017)['iot']['telemetria_enriquecida']

for mensaje in consumer:
    doc = mensaje.value
    doc.update(sensores_info[doc["sensor_id"]])
    doc["timestamp"] = datetime.now().isoformat()
    coleccion.insert_one(doc)
    print(doc)