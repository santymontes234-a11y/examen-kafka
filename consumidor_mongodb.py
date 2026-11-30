from kafka import KafkaConsumer
from pymongo import MongoClient
import json

consumer = KafkaConsumer(
    'alertas-criticas',
    bootstrap_servers=['localhost:9092'],
    group_id='grupo-mongodb',
    auto_offset_reset='earliest',
    value_deserializer=lambda m: json.loads(m.decode('utf-8'))
)

coleccion = MongoClient('localhost', 27017)['iot']['alertas_temperatura']

for mensaje in consumer:
    coleccion.insert_one(mensaje.value)
    print(mensaje.value)