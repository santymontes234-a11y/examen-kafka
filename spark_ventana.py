from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json, to_timestamp, window, avg, round as sround
from pyspark.sql.types import StructType, StructField, StringType, DoubleType

spark = SparkSession.builder \
    .appName("ventana") \
    .config("spark.jars.packages", "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0") \
    .getOrCreate()

spark.sparkContext.setLogLevel("ERROR")

esquema = StructType([
    StructField("sensor_id", StringType()),
    StructField("temperatura", DoubleType()),
    StructField("timestamp", StringType())
])

df = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", "localhost:9092") \
    .option("subscribe", "alertas-criticas") \
    .option("startingOffsets", "latest") \
    .load()

datos = df.selectExpr("CAST(value AS STRING) AS json") \
    .select(from_json(col("json"), esquema).alias("d")) \
    .select("d.*") \
    .withColumn("ts", to_timestamp("timestamp"))

resultado = datos \
    .withWatermark("ts", "30 seconds") \
    .groupBy(window("ts", "30 seconds", "10 seconds"), "sensor_id") \
    .agg(sround(avg("temperatura"), 2).alias("temp_media"))

query = resultado.writeStream \
    .outputMode("update") \
    .format("console") \
    .option("truncate", False) \
    .trigger(processingTime="10 seconds") \
    .start()

query.awaitTermination()