from dataclasses import astuple
from datetime import timedelta, timezone

from delta.tables import DeltaTable
from pyspark.sql import functions as F

from traffic.catalog import SEGMENTS
from traffic.storage import (
    DIM_MINUTE, DIM_SEGMENT, FACT_QUALITY, FACT_TRAFFIC, SILVER, checkpoint, ensure_table,
)

TRAFFIC_KEY = ("minute_utc", "segment_id")
QUALITY_KEY = ("minute_utc", "quality_status", "quality_reason")
TRAFFIC_TIME_ZONE = "Asia/Kolkata"


def dimensions(spark):
    segments = spark.createDataFrame(
        [astuple(segment) for segment in SEGMENTS],
        "segment_id STRING, corridor STRING, direction STRING, lanes INT, speed_limit_kmh INT",
    )
    minute = F.col("minute_of_day_id")
    hour = F.floor(minute / 60).cast("int")
    time_of_day = spark.range(1440).select(F.col("id").cast("int").alias("minute_of_day_id")).select(
        "minute_of_day_id",
        hour.alias("hour_ist"),
        (minute % 60).alias("minute_ist"),
        F.when(hour.between(8, 10), "Morning peak")
        .when(hour.between(17, 20), "Evening peak")
        .otherwise("Off-peak").alias("daypart"),
    )
    segments.write.format("delta").mode("ignore").save(DIM_SEGMENT)
    time_of_day.write.format("delta").mode("ignore").save(DIM_MINUTE)
    return segments


def traffic_events(ledger):
    return ledger.where(F.col("quality_status") == "accepted").withColumn(
        "minute_utc", F.date_trunc("minute", "event_time")
    )


def traffic_fact(events, segments):
    local_minute = F.from_utc_timestamp("minute_utc", TRAFFIC_TIME_ZONE)
    return (
        events.groupBy(*TRAFFIC_KEY).agg(
            F.count("*").alias("observations"),
            F.sum("vehicle_count").alias("vehicle_count"),
            F.sum("truck_count").alias("truck_count"),
            F.sum(F.coalesce(F.col("avg_speed_kmh") * F.col("vehicle_count"), F.lit(0.0)))
            .alias("speed_vehicle_kmh"),
            F.sum("occupancy_pct").alias("occupancy_sum_pct"),
            F.sum((F.col("weather") == "RAIN").cast("long")).alias("rain_observations"),
            F.max("event_time").alias("latest_event_utc"),
        )
        .join(F.broadcast(segments.select("segment_id", "speed_limit_kmh")), "segment_id")
        .withColumn("service_date", F.to_date(local_minute))
        .withColumn("minute_of_day_id", F.hour(local_minute) * 60 + F.minute(local_minute))
        .withColumn("truck_share_pct", F.try_divide(F.col("truck_count") * 100, "vehicle_count"))
        .withColumn("weighted_speed_kmh", F.try_divide("speed_vehicle_kmh", "vehicle_count"))
        .withColumn("average_occupancy_pct", F.col("occupancy_sum_pct") / F.col("observations"))
        .withColumn(
            "congested",
            F.coalesce(F.col("weighted_speed_kmh") <= F.col("speed_limit_kmh") * 0.50, F.lit(False))
            | (F.col("average_occupancy_pct") >= 75),
        )
        .drop("speed_limit_kmh")
    )


def affected_minutes(events, batch, keys, timestamp_column):
    touched = batch.select(*keys).distinct()
    bounds = touched.agg(F.min("minute_utc").alias("first"), F.max("minute_utc").alias("last")).first()
    if bounds.first is None:
        return None
    first = bounds.first.replace(tzinfo=timezone.utc)
    end = bounds.last.replace(tzinfo=timezone.utc) + timedelta(minutes=1)
    return (
        events.where((F.col(timestamp_column) >= first) & (F.col(timestamp_column) < end))
        .join(touched, list(keys), "left_semi")
    )


def merge_fact(batch, path, keys):
    match = " AND ".join(f"fact.{column} = incoming.{column}" for column in keys)
    (
        DeltaTable.forPath(batch.sparkSession, path).alias("fact")
        .merge(batch.alias("incoming"), match)
        .whenMatchedUpdateAll()
        .whenNotMatchedInsertAll()
        .execute()
    )


def quality_events(ledger):
    return ledger.withColumn(
        "arrival_utc", F.coalesce("kafka_timestamp", "bronze_written_at")
    ).withColumn("minute_utc", F.date_trunc("minute", "arrival_utc"))


def quality_fact(events):
    return events.groupBy(*QUALITY_KEY).agg(F.count("*").alias("record_count"))


def write_gold(batch, _batch_id):
    spark = batch.sparkSession
    ledger = spark.read.format("delta").load(SILVER)
    events = affected_minutes(traffic_events(ledger), traffic_events(batch), TRAFFIC_KEY, "event_time")
    if events is not None:
        segments = spark.read.format("delta").load(DIM_SEGMENT)
        merge_fact(traffic_fact(events, segments), FACT_TRAFFIC, TRAFFIC_KEY)


def write_quality(batch, _batch_id):
    ledger = batch.sparkSession.read.format("delta").load(SILVER)
    quality = affected_minutes(quality_events(ledger), quality_events(batch), QUALITY_KEY, "arrival_utc")
    if quality is not None:
        merge_fact(quality_fact(quality), FACT_QUALITY, QUALITY_KEY)


def start_gold(spark):
    segments = dimensions(spark)
    ledger = spark.read.format("delta").load(SILVER)
    ensure_table(spark, FACT_TRAFFIC, traffic_fact(traffic_events(ledger), segments).schema)
    return (
        spark.readStream.format("delta").option("maxFilesPerTrigger", "24").load(SILVER)
        .writeStream.queryName("gold")
        .option("checkpointLocation", checkpoint("gold"))
        .trigger(processingTime="10 seconds")
        .foreachBatch(write_gold)
        .start()
    )


def start_quality(spark):
    ledger = spark.read.format("delta").load(SILVER)
    ensure_table(spark, FACT_QUALITY, quality_fact(quality_events(ledger)).schema)
    return (
        spark.readStream.format("delta").option("maxFilesPerTrigger", "24").load(SILVER)
        .writeStream.queryName("gold_quality")
        .option("checkpointLocation", checkpoint("gold_quality"))
        .trigger(processingTime="10 seconds")
        .foreachBatch(write_quality)
        .start()
    )
