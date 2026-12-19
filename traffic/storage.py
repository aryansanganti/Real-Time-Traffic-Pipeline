from traffic.config import LAKE_ROOT

BRONZE = str(LAKE_ROOT / "bronze" / "kafka_events")
SILVER = str(LAKE_ROOT / "silver" / "event_ledger")
DIM_SEGMENT = str(LAKE_ROOT / "gold" / "dim_segment")
DIM_MINUTE = str(LAKE_ROOT / "gold" / "dim_minute_of_day")
FACT_TRAFFIC = str(LAKE_ROOT / "gold" / "fact_traffic_minute")
FACT_QUALITY = str(LAKE_ROOT / "gold" / "fact_quality_minute")
KAFKA_ID = ("topic", "kafka_partition", "kafka_offset")


def checkpoint(stage: str) -> str:
    return str(LAKE_ROOT / "checkpoints" / stage)


def ensure_table(spark, path: str, schema, *, append_only: bool = False) -> None:
    from delta.tables import DeltaTable

    if not DeltaTable.isDeltaTable(spark, path):
        writer = spark.createDataFrame([], schema).write.format("delta").mode("errorifexists")
        if append_only:
            writer = writer.option("delta.appendOnly", "true")
        writer.save(path)
