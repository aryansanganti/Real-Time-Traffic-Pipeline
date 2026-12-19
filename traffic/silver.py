from delta.tables import DeltaTable
from pyspark.sql import Window, functions as F
from pyspark.sql.types import DoubleType, IntegerType, StringType, StructType

from traffic.catalog import SEGMENTS, WEATHER
from traffic.storage import BRONZE, KAFKA_ID, SILVER, checkpoint, ensure_table

SCHEMA = (
    StructType()
    .add("schema_version", IntegerType())
    .add("event_id", StringType())
    .add("segment_id", StringType())
    .add("event_time", StringType())
    .add("vehicle_count", IntegerType())
    .add("truck_count", IntegerType())
    .add("avg_speed_kmh", DoubleType())
    .add("occupancy_pct", DoubleType())
    .add("weather", StringType())
    .add("_corrupt_record", StringType())
)
SEGMENT_IDS = tuple(road.segment_id for road in SEGMENTS)
TIMESTAMP_FORMAT = r"^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(\.\d{1,6})?(Z|[+-]\d{2}:\d{2})$"
UUID_FORMAT = r"^[0-9a-f]{8}(-[0-9a-f]{4}){3}-[0-9a-f]{12}$"


def validated(bronze):
    decoded = F.from_json(
        F.col("raw_value").cast("string"),
        SCHEMA,
        {
            "mode": "PERMISSIVE",
            "columnNameOfCorruptRecord": "_corrupt_record",
            "allowSingleQuotes": "false",
            "allowNonNumericNumbers": "false",
        },
    )
    events = bronze.withColumn("payload", decoded).select(
        *KAFKA_ID, "kafka_timestamp", "bronze_written_at", "payload.*",
        F.col("payload").isNull().alias("missing_payload"),
    )
    events = (
        events.withColumn("event_id", F.lower(F.trim("event_id")))
        .withColumn("segment_id", F.upper(F.trim("segment_id")))
        .withColumn("weather", F.upper(F.trim("weather")))
        .withColumn(
            "event_time",
            F.when(F.col("event_time").rlike(TIMESTAMP_FORMAT), F.try_to_timestamp("event_time")),
        )
    )

    def missing_or_false(condition):
        return ~F.coalesce(condition, F.lit(False))

    vehicles = F.col("vehicle_count")
    speed = F.col("avg_speed_kmh")
    broker_time = F.col("kafka_timestamp")
    event_time = F.col("event_time")
    speed_valid = ((vehicles == 0) & speed.isNull()) | ((vehicles > 0) & speed.between(0, 150))
    reason = (
        F.when(F.col("missing_payload") | F.col("_corrupt_record").isNotNull(), "malformed_payload")
        .when(missing_or_false(F.col("schema_version") == 1), "unsupported_schema")
        .when(missing_or_false(F.col("event_id").rlike(UUID_FORMAT)), "invalid_event_id")
        .when(missing_or_false(F.col("segment_id").isin(*SEGMENT_IDS)), "unknown_segment")
        .when(event_time.isNull(), "invalid_event_time")
        .when(broker_time.isNull(), "missing_broker_time")
        .when(event_time < broker_time - F.expr("INTERVAL 10 MINUTES"), "late_event")
        .when(event_time > broker_time + F.expr("INTERVAL 30 SECONDS"), "future_event")
        .when(missing_or_false(vehicles.between(0, 180)), "invalid_vehicle_count")
        .when(missing_or_false(F.col("truck_count").between(0, vehicles)), "invalid_truck_count")
        .when(missing_or_false(speed_valid), "invalid_speed")
        .when(missing_or_false(F.col("occupancy_pct").between(0, 100)), "invalid_occupancy")
        .when(missing_or_false(F.col("weather").isin(*WEATHER)), "invalid_weather")
    )
    return events.withColumn("quality_reason", reason).drop("missing_payload", "_corrupt_record")


def write_silver(batch, _batch_id: int) -> None:
    if batch.isEmpty():
        return
    spark = batch.sparkSession
    known = (
        spark.read.format("delta").load(SILVER)
        .where(F.col("quality_status") == "accepted")
        .select("event_id", F.lit(True).alias("already_seen"))
    )
    checked = validated(batch)
    ordering = Window.partitionBy("event_id").orderBy("kafka_timestamp", *KAFKA_ID)
    ranked = (
        checked.where(F.col("quality_reason").isNull())
        .withColumn("occurrence", F.row_number().over(ordering))
        .join(known, "event_id", "left")
    )
    is_duplicate = F.col("already_seen").isNotNull() | (F.col("occurrence") > 1)
    valid_rows = (
        ranked.withColumn("quality_status", F.when(is_duplicate, "duplicate").otherwise("accepted"))
        .withColumn("quality_reason", F.when(is_duplicate, "duplicate_event_id").otherwise("ok"))
        .drop("already_seen", "occurrence")
    )
    rejected = checked.where(F.col("quality_reason").isNotNull()).withColumn(
        "quality_status", F.lit("rejected")
    )
    ledger_rows = valid_rows.unionByName(rejected)
    match = " AND ".join(f"ledger.{col} = incoming.{col}" for col in KAFKA_ID)
    (
        DeltaTable.forPath(spark, SILVER).alias("ledger")
        .merge(ledger_rows.alias("incoming"), match)
        .whenNotMatchedInsertAll()
        .execute()
    )


def start_silver(spark):
    raw = spark.read.format("delta").load(BRONZE)
    schema = validated(raw).withColumn("quality_status", F.lit("").cast("string")).schema
    ensure_table(spark, SILVER, schema, append_only=True)
    if "bronze_written_at" not in spark.read.format("delta").load(SILVER).columns:
        # Upgrade ledgers from before Gold began tracking data quality.
        path = SILVER.replace("`", "``")
        spark.sql(f"ALTER TABLE delta.`{path}` ADD COLUMNS (bronze_written_at TIMESTAMP)")
    return (
        spark.readStream.format("delta").option("maxFilesPerTrigger", "24").load(BRONZE)
        .writeStream.queryName("silver")
        .option("checkpointLocation", checkpoint("silver"))
        .trigger(processingTime="10 seconds")
        .foreachBatch(write_silver)
        .start()
    )
