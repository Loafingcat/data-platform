from __future__ import annotations

import math
import random
import time
from datetime import datetime, timedelta, timezone
from typing import Any

import pandas as pd
import requests
import streamlit as st


ASSETS = [
    {
        "asset_id": "power-meter-01",
        "asset_type": "power_meter",
        "metrics": [
            {"metric": "voltage", "unit": "V"},
            {"metric": "current", "unit": "A"},
            {"metric": "power", "unit": "kW"},
        ],
    },
    {
        "asset_id": "power-meter-02",
        "asset_type": "power_meter",
        "metrics": [
            {"metric": "voltage", "unit": "V"},
            {"metric": "current", "unit": "A"},
            {"metric": "power", "unit": "kW"},
        ],
    },
    {
        "asset_id": "motor-01",
        "asset_type": "motor",
        "metrics": [
            {"metric": "rpm", "unit": "rpm"},
            {"metric": "temperature", "unit": "degC"},
            {"metric": "vibration", "unit": "mm/s"},
        ],
    },
    {
        "asset_id": "motor-02",
        "asset_type": "motor",
        "metrics": [
            {"metric": "rpm", "unit": "rpm"},
            {"metric": "temperature", "unit": "degC"},
            {"metric": "vibration", "unit": "mm/s"},
        ],
    },
    {
        "asset_id": "conveyor-01",
        "asset_type": "conveyor",
        "metrics": [
            {"metric": "speed", "unit": "m/s"},
            {"metric": "load", "unit": "%"},
            {"metric": "temperature", "unit": "degC"},
        ],
    },
]

METRIC_BASELINES = {
    "voltage": 221.0,
    "current": 18.0,
    "power": 8.5,
    "rpm": 1510.0,
    "temperature": 58.0,
    "vibration": 2.1,
    "speed": 2.4,
    "load": 63.0,
}

METRIC_AMPLITUDES = {
    "voltage": 4.0,
    "current": 3.0,
    "power": 1.4,
    "rpm": 90.0,
    "temperature": 5.0,
    "vibration": 0.45,
    "speed": 0.35,
    "load": 11.0,
}

STAGES = [
    ("Simulator", "Modbus TCP", "Generates industrial sensor readings"),
    ("Collector", "Java/Spring", "Validates contracts and writes Kafka events"),
    ("Kafka", "readings.raw", "Buffers valid readings and preserves order by asset"),
    ("Streaming", "PySpark", "Consumes Kafka and commits micro-batches"),
    ("TimescaleDB", "Hypertable", "Stores idempotent upserts for realtime queries"),
    ("Lakehouse/API", "Parquet + FastAPI", "Serves batch analytics and dashboard APIs"),
]


st.set_page_config(
    page_title="Industrial Timeseries Platform Demo",
    page_icon="",
    layout="wide",
)


def asset_options() -> list[str]:
    return [asset["asset_id"] for asset in ASSETS]


def metrics_for(asset_id: str) -> list[dict[str, str]]:
    for asset in ASSETS:
        if asset["asset_id"] == asset_id:
            return asset["metrics"]
    return []


def metric_unit(asset_id: str, metric: str) -> str:
    for item in metrics_for(asset_id):
        if item["metric"] == metric:
            return item["unit"]
    return ""


def demo_value(asset_id: str, metric: str, step: int) -> float:
    phase_seed = sum(ord(ch) for ch in f"{asset_id}:{metric}") % 17
    baseline = METRIC_BASELINES[metric]
    amplitude = METRIC_AMPLITUDES[metric]
    wave = math.sin((step + phase_seed) / 6.0)
    noise = random.Random(step + phase_seed).uniform(-0.18, 0.18)
    return round(baseline + amplitude * wave + amplitude * noise, 2)


def make_demo_latest(step: int) -> list[dict[str, Any]]:
    now = datetime.now(timezone.utc)
    readings = []
    for asset in ASSETS:
        for metric in asset["metrics"]:
            readings.append(
                {
                    "asset_id": asset["asset_id"],
                    "metric": metric["metric"],
                    "unit": metric["unit"],
                    "value": demo_value(asset["asset_id"], metric["metric"], step),
                    "event_time": now.isoformat(),
                    "ingest_time": (now + timedelta(milliseconds=12)).isoformat(),
                    "quality": "ok",
                }
            )
    return readings


def make_demo_series(asset_id: str, metric: str, step: int) -> pd.DataFrame:
    now = datetime.now(timezone.utc)
    rows = []
    for i in range(90, -1, -1):
        t = now - timedelta(seconds=i * 2)
        rows.append(
            {
                "event_time": t,
                "value": demo_value(asset_id, metric, step - i),
            }
        )
    return pd.DataFrame(rows)


@st.cache_data(ttl=2)
def api_get_json(base_url: str, path: str) -> Any:
    response = requests.get(f"{base_url.rstrip('/')}{path}", timeout=3)
    response.raise_for_status()
    return response.json()


def fetch_live_latest(base_url: str, asset_id: str) -> list[dict[str, Any]]:
    return api_get_json(base_url, f"/readings/latest?asset_id={asset_id}")


def fetch_live_assets(base_url: str) -> list[dict[str, Any]]:
    return api_get_json(base_url, "/assets")


def live_series_from_latest(latest: list[dict[str, Any]], metric: str) -> pd.DataFrame:
    selected = next(item for item in latest if item["metric"] == metric)
    event_time = pd.to_datetime(selected["event_time"], utc=True)
    return pd.DataFrame([{"event_time": event_time, "value": selected["value"]}])


def render_stage_map() -> None:
    cols = st.columns(len(STAGES))
    for idx, (name, tech, detail) in enumerate(STAGES):
        with cols[idx]:
            st.markdown(
                f"""
                <div class="stage-card">
                    <div class="stage-index">{idx + 1}</div>
                    <div class="stage-name">{name}</div>
                    <div class="stage-tech">{tech}</div>
                    <div class="stage-detail">{detail}</div>
                </div>
                """,
                unsafe_allow_html=True,
            )


def render_css() -> None:
    st.markdown(
        """
        <style>
        .block-container {
            padding-top: 3.25rem;
            padding-bottom: 2rem;
        }
        h1, h2, h3 {
            letter-spacing: 0;
        }
        .hero {
            border-left: 5px solid #00a884;
            padding: 0.25rem 0 0.25rem 1rem;
            margin-bottom: 1rem;
            padding-right: 10rem;
        }
        .hero-title {
            font-size: 2rem;
            font-weight: 750;
            line-height: 1.15;
        }
        .hero-subtitle {
            color: #596579;
            font-size: 1rem;
            margin-top: 0.35rem;
        }
        .stage-card {
            min-height: 152px;
            border: 1px solid #d9e1ec;
            border-radius: 8px;
            padding: 0.85rem;
            background: #ffffff;
        }
        .stage-index {
            width: 28px;
            height: 28px;
            border-radius: 50%;
            background: #0f766e;
            color: white;
            display: flex;
            align-items: center;
            justify-content: center;
            font-size: 0.85rem;
            font-weight: 700;
            margin-bottom: 0.6rem;
        }
        .stage-name {
            font-weight: 750;
            font-size: 1rem;
            color: #172033;
        }
        .stage-tech {
            color: #0f766e;
            font-size: 0.82rem;
            font-weight: 650;
            margin-top: 0.1rem;
        }
        .stage-detail {
            color: #596579;
            font-size: 0.8rem;
            line-height: 1.35;
            margin-top: 0.55rem;
        }
        .status-pill {
            display: inline-block;
            border-radius: 999px;
            padding: 0.25rem 0.6rem;
            font-size: 0.8rem;
            font-weight: 700;
            background: #dcfce7;
            color: #166534;
        }
        .note {
            color: #596579;
            font-size: 0.9rem;
        }
        @media (max-width: 900px) {
            .block-container {
                padding-top: 4rem;
            }
            .hero {
                padding-right: 0;
            }
            .hero-title {
                font-size: 1.55rem;
            }
        }
        </style>
        """,
        unsafe_allow_html=True,
    )


def main() -> None:
    render_css()

    if "step" not in st.session_state:
        st.session_state.step = int(time.time())

    with st.sidebar:
        st.header("Demo Controls")
        mode = st.radio("Data source", ["Demo data", "Live API"], horizontal=False)
        api_base_url = st.text_input("FastAPI base URL", "http://localhost:8000")
        auto_refresh = st.toggle("Auto refresh", value=True)
        refresh_seconds = st.slider("Refresh interval", 1, 10, 2)
        selected_asset = st.selectbox("Asset", asset_options(), index=2)
        metric_names = [item["metric"] for item in metrics_for(selected_asset)]
        selected_metric = st.selectbox("Metric", metric_names)

    st.markdown(
        """
        <div class="hero">
            <div class="hero-title">Industrial Timeseries Platform Live Demo</div>
            <div class="hero-subtitle">
                Modbus sensor simulation, Kafka ingestion, Spark streaming, TimescaleDB storage,
                Lakehouse batch processing, FastAPI access, and operations monitoring.
            </div>
        </div>
        """,
        unsafe_allow_html=True,
    )

    live_error = None
    latest = []
    assets = ASSETS
    if mode == "Live API":
        try:
            assets = fetch_live_assets(api_base_url)
            latest = fetch_live_latest(api_base_url, selected_asset)
        except requests.RequestException as exc:
            live_error = str(exc)

    if mode == "Demo data" or live_error:
        if live_error:
            st.warning(
                "Live API is not reachable, so the dashboard is showing generated demo data. "
                f"Error: {live_error}"
            )
        st.session_state.step += 1
        latest_all = make_demo_latest(st.session_state.step)
        latest = [item for item in latest_all if item["asset_id"] == selected_asset]
        series_df = make_demo_series(selected_asset, selected_metric, st.session_state.step)
        total_rows = 9_438_156 + st.session_state.step * 15
        source_label = "Demo data"
    else:
        series_df = live_series_from_latest(latest, selected_metric)
        total_rows = None
        source_label = "Live API"

    selected_latest = next(item for item in latest if item["metric"] == selected_metric)
    latest_event = selected_latest["event_time"]

    top_cols = st.columns([1.1, 1.1, 1.1, 1.1])
    top_cols[0].metric("Data source", source_label)
    top_cols[1].metric("Assets", len(assets))
    top_cols[2].metric(
        f"{selected_asset} / {selected_metric}",
        f"{selected_latest['value']} {selected_latest['unit']}",
    )
    if total_rows is None:
        top_cols[3].metric("Latest event", latest_event.split(".")[0].replace("T", " "))
    else:
        top_cols[3].metric("Stored rows", f"{total_rows:,}")

    st.markdown("### End-to-End Pipeline")
    render_stage_map()

    st.markdown("### Live Sensor Trace")
    chart_df = series_df.set_index("event_time")
    st.line_chart(chart_df, height=300)

    table_cols = st.columns([1.2, 0.8])
    with table_cols[0]:
        st.markdown("### Latest Readings")
        latest_df = pd.DataFrame(latest)
        st.dataframe(
            latest_df[["asset_id", "metric", "value", "unit", "event_time", "ingest_time"]],
            use_container_width=True,
            hide_index=True,
        )

    with table_cols[1]:
        st.markdown("### What This Proves")
        st.markdown(
            """
            <span class="status-pill">running demo</span>

            - Contract validation before Kafka publish
            - Dead-letter path for invalid readings
            - Spark checkpoint plus TimescaleDB upsert
            - Hypertable storage for realtime time-series lookup
            - Bronze/Silver/Gold Lakehouse batch design
            - Airflow, Prometheus, Grafana-ready operations layer
            """,
            unsafe_allow_html=True,
        )

    st.markdown("### API Example")
    st.code(
        f"GET /readings/latest?asset_id={selected_asset}\n"
        f"GET /readings/aggregate?asset_id={selected_asset}&metric={selected_metric}&start=...&end=...",
        language="http",
    )

    st.caption(
        "Streamlit Cloud uses demo data by default. Use Live API mode locally when the full Docker Compose stack is running."
    )

    if auto_refresh:
        time.sleep(refresh_seconds)
        st.rerun()


if __name__ == "__main__":
    main()
