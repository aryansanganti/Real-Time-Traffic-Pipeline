import logging
import signal
from threading import Event

from pyspark.sql import SparkSession

from traffic.bronze import start_bronze
from traffic.gold import start_gold, start_quality
from traffic.silver import start_silver

LOGGER = logging.getLogger(__name__)


def spark_session(app_name: str) -> SparkSession:
    spark = (
        SparkSession.builder.appName(app_name)
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.databricks.delta.snapshotPartitions", "4")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")
    return spark


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    stopping = Event()

    def stop(_signum, _frame):
        stopping.set()

    signal.signal(signal.SIGINT, stop)
    signal.signal(signal.SIGTERM, stop)
    spark = spark_session("traffic-streaming")
    queries = []
    try:
        queries.append(start_bronze(spark))
        queries.append(start_silver(spark))
        queries.append(start_gold(spark))
        queries.append(start_quality(spark))
        reported = {}
        while not stopping.is_set() and not spark.streams.awaitAnyTermination(2):
            for query in queries:
                for progress in query.recentProgress:
                    batch_id = progress["batchId"]
                    if progress["numInputRows"] and batch_id > reported.get(query.name, -1):
                        LOGGER.info(
                            "stage=%s batch=%s input_rows=%s duration_ms=%s",
                            query.name, batch_id, progress["numInputRows"], progress["batchDuration"],
                        )
                        reported[query.name] = batch_id
        if not stopping.is_set():
            raise RuntimeError("A traffic streaming query stopped unexpectedly.")
    finally:
        for query in reversed(queries):
            query.stop()
        spark.stop()


if __name__ == "__main__":
    main()
