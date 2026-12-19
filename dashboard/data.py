from datetime import datetime

import pandas as pd
import streamlit as st
from deltalake import DeltaTable
from deltalake.exceptions import TableNotFoundError

from traffic.storage import DIM_SEGMENT, FACT_QUALITY, FACT_TRAFFIC

# The dashboard image uses delta-rs and does not import PySpark.
TRAFFIC_COLUMNS = [
    "minute_utc", "segment_id", "vehicle_count", "truck_count", "speed_vehicle_kmh",
    "occupancy_sum_pct", "observations", "congested", "latest_event_utc",
]
QUALITY_COLUMNS = ["minute_utc", "quality_status", "quality_reason", "record_count"]
IST = "Asia/Kolkata"


@st.cache_data(ttl=8, show_spinner=False)
def read_gold(cutoff: datetime):
    try:
        segments = DeltaTable(DIM_SEGMENT).to_pandas(columns=["segment_id", "corridor", "direction"])
        filters = [("minute_utc", ">=", cutoff)]
        traffic = DeltaTable(FACT_TRAFFIC).to_pandas(columns=TRAFFIC_COLUMNS, filters=filters)
        quality = DeltaTable(FACT_QUALITY).to_pandas(columns=QUALITY_COLUMNS, filters=filters)
    except TableNotFoundError:
        return None
    traffic = traffic.merge(segments, on="segment_id", how="left", validate="many_to_one")
    return traffic, quality, sorted(segments["corridor"].unique())


def wall_clock_for_chart(series: pd.Series) -> pd.Series:
    # Keep Asia/Kolkata axis labels stable when the browser runs in another time zone.
    return pd.to_datetime(series, utc=True).dt.tz_convert(IST).dt.tz_localize(None).dt.tz_localize("UTC")


def segment_summary(traffic: pd.DataFrame) -> pd.DataFrame:
    result = (
        traffic.groupby(["corridor", "direction"], as_index=False)
        .agg(
            vehicles=("vehicle_count", "sum"),
            speed_total=("speed_vehicle_kmh", "sum"),
            occupancy_total=("occupancy_sum_pct", "sum"),
            observations=("observations", "sum"),
            congested_minutes=("congested", "sum"),
        )
        .sort_values(["vehicles", "corridor", "direction"], ascending=[False, True, True])
    )
    result["speed_kmh"] = result["speed_total"] / result["vehicles"].where(result["vehicles"] > 0)
    result["occupancy_pct"] = result["occupancy_total"] / result["observations"]
    return result[["corridor", "direction", "vehicles", "speed_kmh", "occupancy_pct", "congested_minutes"]]
