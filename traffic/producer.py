import argparse
import json
import logging
import random
import signal
from datetime import datetime, timedelta, timezone
from threading import Event
from uuid import uuid4
from zoneinfo import ZoneInfo

from confluent_kafka import KafkaException, Producer

from traffic.catalog import SEGMENTS, WEATHER, RoadSegment
from traffic.config import BROKERS, TOPIC

LOCAL_TIME = ZoneInfo("Asia/Kolkata")
LOGGER = logging.getLogger(__name__)


def observation(road: RoadSegment, now: datetime, rng: random.Random) -> dict:
    hour = now.astimezone(LOCAL_TIME).hour
    rush_hour = 8 <= hour < 11 or 17 <= hour < 21
    weather = rng.choices(WEATHER, weights=(6, 3, 1))[0]
    congestion = min(0.98, rng.betavariate(3, 4) + 0.25 * rush_hour + 0.12 * (weather == "RAIN"))
    vehicles = max(0, round(road.lanes * (1 + 5 * congestion) + rng.gauss(0, 3)))
    return {
        "schema_version": 1,
        "event_id": str(uuid4()),
        "segment_id": road.segment_id,
        "event_time": now.isoformat(timespec="milliseconds"),
        "vehicle_count": vehicles,
        "truck_count": rng.randint(0, vehicles // 4),
        "avg_speed_kmh": round(road.speed_limit_kmh * (1 - 0.76 * congestion), 1) if vehicles else None,
        "occupancy_pct": round(congestion * 100, 1),
        "weather": weather,
    }


def corrupt(event: dict, rng: random.Random) -> bytes:
    bad_record = rng.choice(
        (
            {"segment_id": "UNKNOWN"},
            {"avg_speed_kmh": -20.0},
            {"vehicle_count": -5},
            {"event_time": "yesterday"},
            {"event_time": (datetime.fromisoformat(event["event_time"]) - timedelta(minutes=30)).isoformat()},
            {"schema_version": 99},
            {"occupancy_pct": None},
            None,
        )
    )
    if bad_record is None:
        return b'{"incomplete":'
    return encode(event | bad_record)


def encode(event: dict) -> bytes:
    return json.dumps(event, separators=(",", ":"), allow_nan=False).encode()


def make_producer() -> Producer:
    return Producer(
        {
            "bootstrap.servers": BROKERS,
            "client.id": "traffic-simulator",
            "enable.idempotence": True,
            "acks": "all",
            "delivery.timeout.ms": 15000,
        }
    )


def publish(producer: Producer, records: list[tuple[str, bytes]]) -> None:
    errors = []

    def delivered(error, _message):
        if error is not None:
            errors.append(error)

    for key, payload in records:
        producer.produce(TOPIC, key=key, value=payload, on_delivery=delivered)
    pending = producer.flush(20)
    if errors:
        raise KafkaException(errors[0])
    if pending:
        raise RuntimeError(f"{pending} Kafka records still await delivery")


def probability(value: str) -> float:
    number = float(value)
    if not 0 <= number <= 1:
        raise argparse.ArgumentTypeError("expected a number between 0 and 1")
    return number


def main() -> None:
    parser = argparse.ArgumentParser(description="Send synthetic road observations to Kafka.")
    parser.add_argument("--interval", type=float, default=5.0)
    parser.add_argument("--batches", type=int, default=0, help="Stop after N batches. Zero runs continuously.")
    parser.add_argument("--bad-rate", type=probability, default=0.12)
    parser.add_argument("--duplicate-rate", type=probability, default=0.08)
    args = parser.parse_args()
    if not 0 < args.interval < float("inf") or args.batches < 0:
        parser.error("Use a finite interval above zero and a non-negative batch count.")

    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    stopping = Event()

    def stop(_signum, _frame):
        stopping.set()

    signal.signal(signal.SIGINT, stop)
    signal.signal(signal.SIGTERM, stop)
    producer = make_producer()
    rng = random.Random()
    batch = 0
    while not stopping.is_set():
        now = datetime.now(timezone.utc)
        records = []
        for road in SEGMENTS:
            event = observation(road, now, rng)
            if rng.random() < args.bad_rate:
                records.append((road.segment_id, corrupt(event, rng)))
                continue
            record = (road.segment_id, encode(event))
            records.append(record)
            if rng.random() < args.duplicate_rate:
                records.append(record)
        publish(producer, records)
        batch += 1
        LOGGER.info("Delivered batch=%d records=%d topic=%s", batch, len(records), TOPIC)
        if args.batches and batch >= args.batches:
            break
        stopping.wait(args.interval)


if __name__ == "__main__":
    main()
