"""Publish a fixed Kafka fixture for the Compose smoke check."""

import sys
from datetime import datetime, timedelta
from uuid import NAMESPACE_URL, uuid5

from traffic.producer import encode, make_producer, publish


def fixture_event(epoch: datetime, label: str, **changes) -> dict:
    return {
        "schema_version": 1,
        "event_id": str(uuid5(NAMESPACE_URL, f"traffic-smoke/{epoch.isoformat()}/{label}")),
        "event_time": epoch.isoformat(),
        "segment_id": "ORR-E",
        "vehicle_count": 10,
        "truck_count": 2,
        "avg_speed_kmh": 20.0,
        "occupancy_pct": 82.0,
        "weather": " rain ",
    } | changes


def main():
    phase = sys.argv[1]
    epoch = datetime.fromisoformat(sys.argv[2])
    base = fixture_event(epoch, "base")
    if phase == "initial":
        payloads = [
            base,
            base,
            fixture_event(
                epoch, "empty", segment_id="HOS-N", vehicle_count=0, truck_count=0,
                avg_speed_kmh=None, occupancy_pct=3.0, weather="clear",
            ),
            fixture_event(epoch, "schema", schema_version=2),
            fixture_event(epoch, "segment", segment_id="OTHER"),
            fixture_event(epoch, "time", event_time="invalid"),
            fixture_event(epoch, "late", event_time=(epoch - timedelta(minutes=35)).isoformat()),
            fixture_event(epoch, "future", event_time=(epoch + timedelta(minutes=35)).isoformat()),
            fixture_event(epoch, "trucks", truck_count=11),
            fixture_event(epoch, "occupancy", occupancy_pct=110),
        ]
        records = [(record["segment_id"], encode(record)) for record in payloads]
        records.append(("ORR-E", b'{"broken":'))
    elif phase == "restart":
        second = fixture_event(
            epoch, "second", vehicle_count=30, truck_count=3, avg_speed_kmh=40.0, occupancy_pct=39.0,
            event_time=(epoch + timedelta(seconds=2)).isoformat(),
        )
        records = [("ORR-E", encode(base)), ("ORR-E", encode(second))]
    else:
        raise ValueError(f"Unknown fixture phase {phase!r}")
    publish(make_producer(), records)
    print(f"Published {len(records)} Kafka records for {phase}", flush=True)


if __name__ == "__main__":
    main()
