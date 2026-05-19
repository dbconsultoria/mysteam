"""
bronze_orders_streaming.py
Consome o tópico Kafka mystream.mydb.tborders e persiste na camada Bronze.
Formato: JSON raw → Parquet particionado por data de ingestão.
"""

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, current_timestamp, to_date

KAFKA_BROKER   = "kafka:29092"
TOPIC          = "mystream.mydb.tborders"
BRONZE_PATH    = "/data/bronze/streaming/orders"
CHECKPOINT     = "/data/checkpoints/bronze/orders"

spark = (
    SparkSession.builder
    .appName("bronze_orders_streaming")
    .config("spark.jars.packages",
            "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("WARN")

# Lê o stream do Kafka
raw = (
    spark.readStream
    .format("kafka")
    .option("kafka.bootstrap.servers", KAFKA_BROKER)
    .option("subscribe", TOPIC)
    .option("startingOffsets", "earliest")
    .load()
)

# Converte value (bytes) → string JSON + adiciona metadados de ingestão
bronze = (
    raw
    .select(
        col("value").cast("string").alias("raw_json"),
        col("topic"),
        col("partition"),
        col("offset"),
        col("timestamp").alias("kafka_timestamp"),
        current_timestamp().alias("ingested_at"),
    )
    .withColumn("ingestion_date", to_date(col("ingested_at")))
)

# Persiste em Parquet particionado por data
query = (
    bronze.writeStream
    .format("parquet")
    .option("path", BRONZE_PATH)
    .option("checkpointLocation", CHECKPOINT)
    .partitionBy("ingestion_date")
    .trigger(processingTime="30 seconds")
    .start()
)

query.awaitTermination()
