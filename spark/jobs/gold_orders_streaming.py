"""
gold_orders_streaming.py
Agrega Silver em near real-time: pedidos por cliente e data.
Output: tabela Gold para consumo analítico via Kyuubi.
Usa foreachBatch para suportar aggregations em streaming.
"""

from pyspark.sql import SparkSession, DataFrame
from pyspark.sql.functions import (
    col, count, current_timestamp, to_date
)
from pyspark.sql.types import (
    StructType, StructField, StringType, TimestampType
)

SILVER_PATH = "/data/silver/streaming/orders"
GOLD_PATH   = "/data/gold/streaming/orders_summary"
CHECKPOINT  = "/data/checkpoints/gold/orders_summary"

spark = (
    SparkSession.builder
    .appName("gold_orders_streaming")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("WARN")

silver_schema = StructType([
    StructField("order_code",      StringType(),   True),
    StructField("customer_code",   StringType(),   True),
    StructField("order_date",      TimestampType(),True),
    StructField("is_deleted",      StringType(),   True),
    StructField("kafka_timestamp", TimestampType(),True),
    StructField("processed_at",    TimestampType(),True),
    StructField("processing_date", StringType(),   True),
])

silver = (
    spark.readStream
    .format("parquet")
    .schema(silver_schema)
    .load(SILVER_PATH)
)

def write_gold(batch_df: DataFrame, batch_id: int):
    """Agrega cada micro-batch e faz upsert na Gold."""
    summary = (
        batch_df
        .withColumn("order_date_only", to_date(col("order_date")))
        .groupBy("customer_code", "order_date_only")
        .agg(count("order_code").alias("total_orders"))
        .withColumn("updated_at", current_timestamp())
    )
    (
        summary.write
        .format("parquet")
        .mode("append")
        .option("path", GOLD_PATH)
        .save()
    )
    print(f"✅ Batch {batch_id} processado — {summary.count()} registros na Gold.")

query = (
    silver.writeStream
    .foreachBatch(write_gold)
    .option("checkpointLocation", CHECKPOINT)
    .trigger(processingTime="60 seconds")
    .start()
)

query.awaitTermination()
