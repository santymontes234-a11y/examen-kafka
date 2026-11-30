from kafka import KafkaConsumer, KafkaProducer
import json

consumer = KafkaConsumer(
    'telemetria-bruta',
    bootstrap_servers=['localhost:9092'],
    group_id='grupo-filtro',
    auto_offset_reset='earliest',
    value_deserializer=lambda m: json.loads(m.decode('utf-8'))
)

producer = KafkaProducer(
    bootstrap_servers=['localhost:9092'],
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)

for mensaje in consumer:
    dato = mensaje.value
    if dato["temperatura"] > 30:
        producer.send('alertas-criticas', value=dato)
        print(f"ALERTA: {dato}")