# Kafka: Actividades 1, 2 y 3

Scripts de Python y PySpark para el examen del tercer parcial. Todos usan un broker de Kafka en modo KRaft (`localhost:9092`) y MongoDB (`localhost:27017`), ambos en contenedores Docker.

## Requisitos

- Docker con los contenedores `kafka-broker-1` (`confluentinc/cp-kafka`) y `mongo`
- Python 3 con `kafka-python-ng`, `pymongo` y `pyspark==3.5.0`
- Java 17 para ejecutar Spark

```bash
python3 -m venv venv
source venv/bin/activate
pip install kafka-python-ng pymongo pyspark==3.5.0
```

## Actividad 1: Enriquecimiento de datos en vuelo

| Script | Descripción |
|---|---|
| `productor_iot.py` | Envía cada 2 segundos al topic `telemetria-iot` un JSON con `sensor_id` (S-01 a S-04) y `temperatura` (15 a 38 ºC). |
| `consumidor_iot.py` | Lee del topic, añade `ubicacion`, `responsable` y `timestamp`, y guarda el documento en la colección `telemetria_enriquecida` de MongoDB. |

## Actividad 2: Pipeline de dos topics

```
productor_sensor.py -> telemetria-bruta -> filtro_alertas.py -> alertas-criticas -> consumidor_mongodb.py -> MongoDB
```

| Script | Descripción |
|---|---|
| `productor_sensor.py` | Envía cada segundo a `telemetria-bruta` un JSON con `sensor_id`, `temperatura` y `timestamp`. |
| `filtro_alertas.py` | Consume `telemetria-bruta` y republica en `alertas-criticas` solo los mensajes con temperatura mayor a 30 ºC. |
| `consumidor_mongodb.py` | Lee `alertas-criticas` e inserta cada mensaje en la colección `alertas_temperatura` de MongoDB. |

## Actividad 3: Spark Structured Streaming

| Script | Descripción |
|---|---|
| `spark_conteo.py` | Lee `alertas-criticas` y muestra en consola, cada 5 segundos, el número de alertas por sensor. |
| `spark_ventana.py` | Calcula la temperatura media por sensor en una ventana de 30 segundos que se desliza cada 10, usando el `timestamp` del mensaje como tiempo del evento y un watermark de 30 segundos. |

Spark se ejecuta con Java 17:

```bash
export JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64
export PATH=$JAVA_HOME/bin:$PATH
python spark_conteo.py
```

## Orden de ejecución

1. Levantar los contenedores: `docker start kafka-broker-1 mongo`
2. Crear los topics necesarios (`telemetria-iot`, `telemetria-bruta`, `alertas-criticas`).
3. Actividad 1: `consumidor_iot.py` y luego `productor_iot.py`.
4. Actividad 2: `consumidor_mongodb.py`, `filtro_alertas.py` y luego `productor_sensor.py`.
5. Actividad 3: con el productor y el filtro activos, lanzar `spark_conteo.py` y `spark_ventana.py`.
