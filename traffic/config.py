import os
from pathlib import Path

BROKERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "127.0.0.1:19092")
TOPIC = "traffic.events.v1"
LAKE_ROOT = Path(os.getenv("TRAFFIC_LAKE_ROOT", "./lake")).resolve()
