"""
silver_orders_streaming.py
Lê Bronze (Parquet streaming), parseia o JSON do Debezium,
aplica tipagem e dedup, persiste na camada Silver.
"""

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, from_json, current_timestamp, to_date, to_timestamp
)
from pyspark.sql.types import (
    StructType, StructField, StringType, IntegerType,
    DoubleType, TimestampType
)

BRONZE_PATH    = "/data/bronze/streaming/orders"
SILVER_PATH    = "/data/silver/streaming/orders"
CHECKPOINT     = "/data/checkpoints/silver/orders"

spark = (
    SparkSession.builder
    .appName("silver_orders_streaming")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("WARN")

# Schema do payload Debezium (após unwrap: ExtractNewRecordState)
order_schema = StructType([
    StructField("OrderCode",     StringType(),  True),
    StructField("CustomerCode",  StringType(),  True),
    StructField("OrderDate",     StringType(),  True),
    StructField("__deleted",     StringType(),  True),  # soft delete do Debezium
])

# Lê Bronze como streaming source
bronze = (
    spark.readStream
    .format("parquet")
    .schema(
        StructType([
            StructField("raw_json",        StringType(),  True),
            StructField("topic",           StringType(),  True),
            StructField("kafka_timestamp", TimestampType(),True),
            StructField("ingested_at",     TimestampType(),True),
            StructField("ingestion_date",  StringType(),  True),
        ])
    )
    .load(BRONZE_PATH)
)

# Parseia JSON e aplica tipagem
silver = (
    bronze
    .withColumn("data", from_json(col("raw_json"), order_schema))
    .select(
        col("data.OrderCode").alias("order_code"),
        col("data.CustomerCode").alias("customer_code"),
        to_timestamp(col("data.OrderDate"), "yyyy-MM-dd HH:mm:ss").alias("order_date"),
        col("data.__deleted").alias("is_deleted"),
        col("kafka_timestamp"),
        current_timestamp().alias("processed_at"),
    )
    .filter(col("order_code").isNotNull())        # remove registros inválidos
    .filter(col("is_deleted") != "true")          # remove soft deletes
    .withColumn("processing_date", to_date(col("processed_at")))
)

query = (
    silver.writeStream
    .format("parquet")
    .option("path", SILVER_PATH)
    .option("checkpointLocation", CHECKPOINT)
    .partitionBy("processing_date")
    .trigger(processingTime="30 seconds")
    .start()
)

query.awaitTermination()
