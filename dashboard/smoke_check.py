"""Inspect actual Delta tables from the reader runtime."""

import math
import sys
import time

import pandas as pd
from deltalake import DeltaTable
from deltalake.exceptions import TableNotFoundError

from traffic.storage import BRONZE, DIM_MINUTE, DIM_SEGMENT, FACT_QUALITY, FACT_TRAFFIC, KAFKA_ID, SILVER

REJECTIONS = {
    "unsupported_schema", "unknown_segment", "invalid_event_time", "late_event",
    "future_event", "invalid_truck_count", "invalid_occupancy", "malformed_payload",
}


def tables():
    return [DeltaTable(path).to_pandas() for path in (BRONZE, SILVER, FACT_TRAFFIC, FACT_QUALITY)]


def verify(phase: str) -> None:
    restart = phase == "restart"
    received = 13 if restart else 11
    vehicles = 40 if restart else 10
    for attempt in range(48):
        try:
            bronze, silver, traffic, quality = tables()
        except TableNotFoundError:
            pass
        else:
            total_traffic = traffic["vehicle_count"].sum()
            total_quality = quality["record_count"].sum()
            if (
                len(silver) >= received
                and total_traffic >= vehicles
                and total_quality >= received
            ):
                break
            if attempt % 6 == 0:
                print(
                    f"Waiting for {phase}: bronze={len(bronze)} silver={len(silver)} "
                    f"vehicles={total_traffic} quality={total_quality}", flush=True,
                )
        time.sleep(5)
    else:
        raise AssertionError(f"Timed out waiting for the {phase} fixture")

    assert len(bronze) == len(silver) == received
    assert set(bronze["kafka_timestamp_type"]) == {1}
    assert b'{"broken":' in set(bronze["raw_value"])
    assert bronze[list(KAFKA_ID)].merge(
        silver[list(KAFKA_ID)], on=list(KAFKA_ID), validate="one_to_one"
    ).shape[0] == received

    statuses = {"accepted": 3 if restart else 2, "duplicate": 2 if restart else 1, "rejected": 8}
    assert silver["quality_status"].value_counts().to_dict() == statuses
    assert quality.groupby("quality_status")["record_count"].sum().to_dict() == statuses
    assert set(silver.loc[silver["quality_status"] == "rejected", "quality_reason"]) == REJECTIONS
    assert set(quality.loc[quality["quality_status"] == "rejected", "quality_reason"]) == REJECTIONS
    accepted = silver.loc[silver["quality_status"] == "accepted"]
    assert accepted["event_id"].is_unique
    assert set(accepted["weather"]) == {"RAIN", "CLEAR"}

    assert len(traffic) == 2
    orr = traffic.set_index("segment_id").loc["ORR-E"]
    assert orr["vehicle_count"] == vehicles
    assert orr["truck_count"] == (5 if restart else 2)
    assert math.isclose(orr["weighted_speed_kmh"], 35.0 if restart else 20.0)
    assert bool(orr["congested"]) is (not restart)
    assert pd.isna(traffic.set_index("segment_id").loc["HOS-N", "weighted_speed_kmh"])

    dim_segment = DeltaTable(DIM_SEGMENT).to_pandas().set_index("segment_id", verify_integrity=True)
    dim_minute = DeltaTable(DIM_MINUTE).to_pandas().set_index("minute_of_day_id", verify_integrity=True)
    assert traffic["segment_id"].isin(dim_segment.index).all()
    assert traffic["minute_of_day_id"].isin(dim_minute.index).all() and len(dim_minute) == 1440
    print(f"PASS {phase}: {received} Kafka records, {statuses}, {vehicles} vehicles", flush=True)


if __name__ == "__main__":
    verify(sys.argv[1])
