from kafka import KafkaConsumer
import json

consumer = KafkaConsumer(
    'votos-eurovision',
    bootstrap_servers=['localhost:9092'],
    group_id='grupo-escrutinio',
    auto_offset_reset='earliest',
    value_deserializer=lambda m: json.loads(m.decode('utf-8')),
    key_deserializer=lambda k: k.decode('utf-8') if k else None
)

for mensaje in consumer:
    print(f"Voto #{mensaje.value['id_voto']} [Partición {mensaje.partition}] {mensaje.key} -> {mensaje.value['candidato']}")