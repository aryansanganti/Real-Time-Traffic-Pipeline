from pyspark.sql import functions as F

from traffic.config import BROKERS, TOPIC
from traffic.storage import BRONZE, checkpoint, ensure_table


def start_bronze(spark):
    raw = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", BROKERS)
        .option("subscribe", TOPIC)
        .option("startingOffsets", "earliest")
        .option("failOnDataLoss", "true")
        .option("maxOffsetsPerTrigger", "2000")
        .option("includeHeaders", "true")
        .load()
        .select(
            "topic",
            F.col("partition").alias("kafka_partition"),
            F.col("offset").alias("kafka_offset"),
            F.col("timestamp").alias("kafka_timestamp"),
            F.col("timestampType").alias("kafka_timestamp_type"),
            F.col("key").alias("raw_key"),
            F.col("value").alias("raw_value"),
            "headers",
            F.current_timestamp().alias("bronze_written_at"),
        )
    )
    ensure_table(spark, BRONZE, raw.schema, append_only=True)
    return (
        raw.writeStream.format("delta")
        .queryName("bronze")
        .option("checkpointLocation", checkpoint("bronze"))
        .outputMode("append")
        .trigger(processingTime="5 seconds")
        .start(BRONZE)
    )
