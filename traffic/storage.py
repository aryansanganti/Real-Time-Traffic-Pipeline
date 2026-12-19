from delta.tables import DeltaTable

from traffic.config import LAKE_ROOT

BRONZE = str(LAKE_ROOT / "bronze" / "kafka_events")


def checkpoint(stage: str) -> str:
    return str(LAKE_ROOT / "checkpoints" / stage)


def ensure_table(spark, path: str, schema, *, append_only: bool = False) -> None:
    if not DeltaTable.isDeltaTable(spark, path):
        writer = spark.createDataFrame([], schema).write.format("delta").mode("errorifexists")
        if append_only:
            writer = writer.option("delta.appendOnly", "true")
        writer.save(path)

SILVER = str(LAKE_ROOT / "silver" / "event_ledger")
KAFKA_ID = ("topic", "kafka_partition", "kafka_offset")
