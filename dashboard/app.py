from datetime import datetime, timedelta, timezone
from html import escape
from pathlib import Path

import altair as alt
import pandas as pd
import streamlit as st
from deltalake.exceptions import DeltaError

from dashboard.data import IST, read_gold, segment_summary, wall_clock_for_chart

GREEN = "#21634E"
TERRACOTTA = "#883A28"
MUTED = "#4E6256"
GRID = "#D9E1D5"
TIME_WINDOWS = {"Last 15 min": 15, "Last 30 min": 30, "Last hour": 60, "Last 3 hours": 180}

st.set_page_config(page_title="Bengaluru traffic", layout="wide")
st.html(Path(__file__).with_name("dashboard.css"))
st.html(
    '<header class="traffic-title"><h1>Bengaluru traffic</h1>'
    '<p>Synthetic road sensors · India Standard Time · Refreshes every 10 seconds</p></header>'
)


def metric_strip(metrics):
    items = "".join(
        f"<div><dt>{escape(label)}</dt><dd>{escape(value)}</dd></div>" for label, value in metrics
    )
    st.html(f'<dl class="traffic-metrics">{items}</dl>')


def chart_style(chart):
    return chart.configure_axis(
        labelColor=MUTED, titleColor=MUTED, gridColor=GRID, domain=False,
        labelFontSize=12, labelPadding=7, tickColor=GRID,
    ).configure_view(stroke=None)


def traffic_panel(traffic):
    if traffic.empty:
        st.info("No traffic observations for this selection. Choose another corridor or a longer window.")
        return

    vehicles = int(traffic["vehicle_count"].sum())
    speed = f"{traffic['speed_vehicle_kmh'].sum() / vehicles:.1f} km/h" if vehicles else "—"
    metric_strip(
        (
            ("Vehicles observed", f"{vehicles:,}"),
            ("Weighted speed", speed),
            ("Congested segment-minutes", f"{traffic['congested'].sum():,}"),
            ("Truck share", f"{traffic['truck_count'].sum() / vehicles:.1%}" if vehicles else "—"),
        )
    )

    st.header("Vehicles by minute")
    minute_counts = traffic.groupby("minute_utc", as_index=False)["vehicle_count"].sum()
    minute_counts["local_minute"] = wall_clock_for_chart(minute_counts["minute_utc"])
    minute_counts["bar_end"] = minute_counts["local_minute"].map(
        lambda timestamp: timestamp.to_pydatetime() + timedelta(seconds=50)
    )
    minute_counts["local_label"] = minute_counts["local_minute"].dt.strftime("%d %b, %H:%M")
    time_domain = [
        minute_counts["local_minute"].min().value // 1_000_000,
        minute_counts["bar_end"].max().value // 1_000_000,
    ]
    vehicle_domain = [0, max(1, int(minute_counts["vehicle_count"].max()))]
    chart = (
        alt.Chart(minute_counts)
        .mark_bar(color=GREEN)
        .encode(
            x=alt.X(
                "local_minute:T", title="Time (IST)", scale=alt.Scale(type="utc", domain=time_domain),
                axis=alt.Axis(format="%H:%M", tickCount=6),
            ),
            x2="bar_end:T",
            y=alt.Y(
                "vehicle_count:Q", title="Vehicles", stack=None,
                scale=alt.Scale(domain=vehicle_domain, nice=True), axis=alt.Axis(tickMinStep=1),
            ),
            tooltip=[
                alt.Tooltip("local_label:N", title="Time (IST)"),
                alt.Tooltip("vehicle_count:Q", title="Vehicles", format=",d"),
            ],
        )
        .properties(height=245, description="Vehicle counts per event minute for the selected corridor.")
    )
    st.altair_chart(chart_style(chart), theme=None, width="stretch")

    st.header("Corridor breakdown")
    summary = segment_summary(traffic)
    st.dataframe(
        summary,
        hide_index=True,
        width="stretch",
        column_config={
            "corridor": "Corridor",
            "direction": "Direction",
            "vehicles": st.column_config.NumberColumn("Vehicles", format="localized"),
            "speed_kmh": st.column_config.NumberColumn("Speed (km/h)", format="%.1f"),
            "occupancy_pct": st.column_config.NumberColumn("Occupancy (%)", format="%.1f"),
            "congested_minutes": "Congested min",
        },
    )
    st.caption("Congestion flags a segment-minute at 50% of its speed limit or below, or at 75% occupancy or above.")
    st.download_button(
        "Download corridor CSV", summary.to_csv(index=False), "traffic-corridors.csv", "text/csv", on_click="ignore",
    )


def quality_panel(quality):
    st.caption("All corridors · Window based on Kafka arrival time")
    if quality.empty:
        st.info("No Kafka records reached Gold in this window. Check the producer and pipeline logs.")
        return
    counts = quality.groupby("quality_status")["record_count"].sum()
    received = int(counts.sum())
    metric_strip(
        (
            ("Records received", f"{received:,}"),
            ("Accepted", f"{counts.get('accepted', 0):,}"),
            ("Duplicates", f"{counts.get('duplicate', 0):,}"),
            ("Rejected", f"{counts.get('rejected', 0):,}"),
        )
    )

    st.header("Rejection reasons")
    rejected = (
        quality.loc[quality["quality_status"] == "rejected"]
        .groupby("quality_reason", as_index=False)["record_count"].sum()
    )
    if rejected.empty:
        st.info("No records failed validation in this window.")
        return
    rejected["Reason"] = rejected["quality_reason"].str.replace("_", " ").str.capitalize()
    reason_domain = [0, int(rejected["record_count"].max())]
    chart = (
        alt.Chart(rejected)
        .mark_bar(color=TERRACOTTA, size=16)
        .encode(
            x=alt.X(
                "record_count:Q", title="Records", stack=None,
                scale=alt.Scale(domain=reason_domain, nice=True), axis=alt.Axis(tickMinStep=1),
            ),
            y=alt.Y("Reason:N", title=None, sort="-x", axis=alt.Axis(labelLimit=170)),
            tooltip=[alt.Tooltip("Reason:N"), alt.Tooltip("record_count:Q", title="Records", format=",d")],
        )
        .properties(height=max(100, 31 * len(rejected)), description="Rejected records by first failed rule.")
    )
    st.altair_chart(chart_style(chart), theme=None, width="stretch")


@st.fragment(run_every="10s")
def dashboard():
    filter_row = st.container(key="traffic_filters")
    time_col, corridor_col = filter_row.columns([1, 1])
    window = time_col.selectbox("Time window", TIME_WINDOWS, index=1)
    now = datetime.now(timezone.utc)
    cutoff = now.replace(second=0, microsecond=0) - timedelta(minutes=TIME_WINDOWS[window] - 1)
    try:
        result = read_gold(cutoff)
    except (DeltaError, OSError, ValueError):
        st.error("Gold tables could not be read. Check the pipeline logs and Delta storage.")
        return
    if result is None:
        st.info("Waiting for Gold tables. Start the pipeline and producer, then allow the first batches to finish.")
        return

    traffic, quality, corridors = result
    corridor = corridor_col.selectbox("Traffic corridor", ["All corridors", *corridors])
    if corridor != "All corridors":
        traffic = traffic.loc[traffic["corridor"] == corridor]

    traffic_tab, quality_tab = st.tabs(["Traffic", "Data quality"])
    with traffic_tab:
        if not traffic.empty:
            latest = pd.to_datetime(traffic["latest_event_utc"], utc=True).max()
            current = (now - latest).total_seconds() < 120
            status = "Current" if current else "Delayed"
            timestamp = latest.tz_convert(IST).strftime("%H:%M:%S IST")
            st.html(
                f'<p class="traffic-status" data-state="{status.lower()}">'
                f"<strong>{status}</strong> · Latest observation at {timestamp}</p>"
            )
        traffic_panel(traffic)
    with quality_tab:
        quality_panel(quality)


dashboard()
