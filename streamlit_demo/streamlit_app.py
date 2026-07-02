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
    (
        "Simulator",
        "Modbus TCP",
        "산업 설비 센서값을 실시간으로 생성",
        "Generates industrial sensor readings",
    ),
    (
        "Collector",
        "Java/Spring",
        "데이터 계약 검증 후 Kafka로 발행",
        "Validates contracts and writes Kafka events",
    ),
    (
        "Kafka",
        "readings.raw",
        "자산 기준 순서를 보존하며 이벤트 버퍼링",
        "Buffers valid readings and preserves order by asset",
    ),
    (
        "Streaming",
        "PySpark",
        "Kafka 이벤트를 micro-batch로 적재",
        "Consumes Kafka and commits micro-batches",
    ),
    (
        "TimescaleDB",
        "Hypertable",
        "멱등 upsert로 실시간 조회 저장소 구성",
        "Stores idempotent upserts for realtime queries",
    ),
    (
        "Lakehouse/API",
        "Parquet + FastAPI",
        "배치 분석과 조회 API 제공",
        "Serves batch analytics and dashboard APIs",
    ),
]

TEXT = {
    "ko": {
        "page_title": "산업 시계열 데이터 플랫폼 데모",
        "sidebar_title": "데모 설정",
        "language": "언어",
        "data_source": "데이터 소스",
        "demo_data": "데모 데이터",
        "live_api": "라이브 API",
        "api_base_url": "FastAPI 주소",
        "auto_refresh": "자동 새로고침",
        "refresh_interval": "새로고침 주기",
        "asset": "설비",
        "metric": "측정 항목",
        "hero_title": "산업 시계열 데이터 플랫폼 실시간 데모",
        "hero_subtitle": (
            "Modbus 센서 시뮬레이션, Kafka 수집, Spark 스트리밍, TimescaleDB 저장, "
            "Lakehouse 배치, FastAPI 조회, 운영 모니터링까지 한 화면에서 보여줍니다."
        ),
        "live_fallback": "라이브 API에 연결할 수 없어 생성된 데모 데이터를 표시합니다.",
        "source_metric": "데이터 소스",
        "assets_metric": "설비 수",
        "latest_event": "최신 이벤트",
        "stored_rows": "저장된 행 수",
        "pipeline": "End-to-End 파이프라인",
        "sensor_trace": "실시간 센서 추이",
        "latest_readings": "최신 센서값",
        "proof_title": "이 화면이 보여주는 것",
        "status": "실행 중인 데모",
        "proof_points": [
            "Kafka 발행 전 데이터 계약 검증",
            "비정상 데이터 dead-letter 분리",
            "Spark checkpoint + TimescaleDB upsert 기반 재처리",
            "Hypertable 기반 실시간 시계열 조회",
            "Bronze/Silver/Gold Lakehouse 배치 설계",
            "Airflow, Prometheus, Grafana 운영 계층",
        ],
        "api_example": "API 예시",
        "caption": (
            "Streamlit Cloud에서는 기본적으로 데모 데이터를 사용합니다. 로컬 Docker Compose "
            "스택이 실행 중이면 Live API 모드로 실제 FastAPI 데이터를 조회할 수 있습니다."
        ),
    },
    "en": {
        "page_title": "Industrial Timeseries Platform Demo",
        "sidebar_title": "Demo Controls",
        "language": "Language",
        "data_source": "Data source",
        "demo_data": "Demo data",
        "live_api": "Live API",
        "api_base_url": "FastAPI base URL",
        "auto_refresh": "Auto refresh",
        "refresh_interval": "Refresh interval",
        "asset": "Asset",
        "metric": "Metric",
        "hero_title": "Industrial Timeseries Platform Live Demo",
        "hero_subtitle": (
            "Modbus sensor simulation, Kafka ingestion, Spark streaming, TimescaleDB storage, "
            "Lakehouse batch processing, FastAPI access, and operations monitoring."
        ),
        "live_fallback": "Live API is not reachable, so the dashboard is showing generated demo data.",
        "source_metric": "Data source",
        "assets_metric": "Assets",
        "latest_event": "Latest event",
        "stored_rows": "Stored rows",
        "pipeline": "End-to-End Pipeline",
        "sensor_trace": "Live Sensor Trace",
        "latest_readings": "Latest Readings",
        "proof_title": "What This Proves",
        "status": "running demo",
        "proof_points": [
            "Contract validation before Kafka publish",
            "Dead-letter path for invalid readings",
            "Spark checkpoint plus TimescaleDB upsert",
            "Hypertable storage for realtime time-series lookup",
            "Bronze/Silver/Gold Lakehouse batch design",
            "Airflow, Prometheus, Grafana-ready operations layer",
        ],
        "api_example": "API Example",
        "caption": (
            "Streamlit Cloud uses demo data by default. Use Live API mode locally when the "
            "full Docker Compose stack is running."
        ),
    },
}


st.set_page_config(
    page_title="산업 시계열 데이터 플랫폼 데모",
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


def render_stage_map(lang: str) -> None:
    cols = st.columns(len(STAGES))
    detail_index = 2 if lang == "ko" else 3
    for idx, (name, tech, ko_detail, en_detail) in enumerate(STAGES):
        detail = (ko_detail, en_detail)[detail_index - 2]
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
        language_label = st.radio("언어 / Language", ["한국어", "English"], horizontal=True)
        lang = "ko" if language_label == "한국어" else "en"
        t = TEXT[lang]

        st.header(t["sidebar_title"])
        mode_label = st.radio(
            t["data_source"],
            [t["demo_data"], t["live_api"]],
            horizontal=False,
        )
        mode = "Live API" if mode_label == t["live_api"] else "Demo data"
        api_base_url = st.text_input(t["api_base_url"], "http://localhost:8000")
        auto_refresh = st.toggle(t["auto_refresh"], value=True)
        refresh_seconds = st.slider(t["refresh_interval"], 1, 10, 2)
        selected_asset = st.selectbox(t["asset"], asset_options(), index=2)
        metric_names = [item["metric"] for item in metrics_for(selected_asset)]
        selected_metric = st.selectbox(t["metric"], metric_names)

    st.markdown(
        f"""
        <div class="hero">
            <div class="hero-title">{t["hero_title"]}</div>
            <div class="hero-subtitle">
                {t["hero_subtitle"]}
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
            st.warning(f"{t['live_fallback']} Error: {live_error}")
        st.session_state.step += 1
        latest_all = make_demo_latest(st.session_state.step)
        latest = [item for item in latest_all if item["asset_id"] == selected_asset]
        series_df = make_demo_series(selected_asset, selected_metric, st.session_state.step)
        total_rows = 9_438_156 + st.session_state.step * 15
        source_label = t["demo_data"]
    else:
        series_df = live_series_from_latest(latest, selected_metric)
        total_rows = None
        source_label = t["live_api"]

    selected_latest = next(item for item in latest if item["metric"] == selected_metric)
    latest_event = selected_latest["event_time"]

    top_cols = st.columns([1.1, 1.1, 1.1, 1.1])
    top_cols[0].metric(t["source_metric"], source_label)
    top_cols[1].metric(t["assets_metric"], len(assets))
    top_cols[2].metric(
        f"{selected_asset} / {selected_metric}",
        f"{selected_latest['value']} {selected_latest['unit']}",
    )
    if total_rows is None:
        top_cols[3].metric(t["latest_event"], latest_event.split(".")[0].replace("T", " "))
    else:
        top_cols[3].metric(t["stored_rows"], f"{total_rows:,}")

    st.markdown(f"### {t['pipeline']}")
    render_stage_map(lang)

    st.markdown(f"### {t['sensor_trace']}")
    chart_df = series_df.set_index("event_time")
    st.line_chart(chart_df, height=300)

    table_cols = st.columns([1.2, 0.8])
    with table_cols[0]:
        st.markdown(f"### {t['latest_readings']}")
        latest_df = pd.DataFrame(latest)
        st.dataframe(
            latest_df[["asset_id", "metric", "value", "unit", "event_time", "ingest_time"]],
            use_container_width=True,
            hide_index=True,
        )

    with table_cols[1]:
        st.markdown(f"### {t['proof_title']}")
        proof_items = "\n".join(f"- {point}" for point in t["proof_points"])
        st.markdown(
            f"""
            <span class="status-pill">{t["status"]}</span>

            {proof_items}
            """,
            unsafe_allow_html=True,
        )

    st.markdown(f"### {t['api_example']}")
    st.code(
        f"GET /readings/latest?asset_id={selected_asset}\n"
        f"GET /readings/aggregate?asset_id={selected_asset}&metric={selected_metric}&start=...&end=...",
        language="http",
    )

    st.caption(t["caption"])

    if auto_refresh:
        time.sleep(refresh_seconds)
        st.rerun()


if __name__ == "__main__":
    main()
