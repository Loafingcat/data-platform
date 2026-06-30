"""S3 하이라이트: 적재 도중 streaming 컨슈머를 강제로 죽였다가 재시작해도
데이터가 누락되거나 중복되지 않는지 실제 docker-compose 스택으로 증명한다.

방법: write_partition()이 TimescaleDB 커밋 직후(체크포인트 갱신 전) 찍는
"[recovery-window]" 로그 줄을 watch해서, 그 순간 컨테이너를 SIGKILL한다 —
"데이터는 이미 적재됐지만 Kafka 오프셋(체크포인트)은 아직 안 올라간" 상태를
의도적으로 재현하는 것. 재시작 후 같은 배치가 재처리되는데, 업서트 키
(event_time, asset_id, metric) 덕분에 중복 없이 끝나야 한다.

사전조건: `docker compose up -d --build timescaledb kafka streaming`로 스택이
이미 떠 있어야 한다(컨테이너 빌드는 이 테스트가 책임지지 않음 — 너무 느려서 매
실행마다 보장하긴 부담스럽고, S3 단계의 다른 수동 검증과 동일한 전제를 따른다).
Docker가 없거나 streaming 컨테이너가 없으면 skip한다.
"""

import json
import queue
import subprocess
import threading
import time
import uuid
from datetime import datetime, timedelta, timezone
from pathlib import Path

import psycopg2
import pytest
from kafka import KafkaProducer

PLATFORM_ROOT = Path(__file__).resolve().parents[2]
CONTAINER = "platform-streaming"
N_READINGS = 20
MARKER = "[recovery-window]"


def _docker_available() -> bool:
    try:
        subprocess.run(["docker", "info"], capture_output=True, timeout=10, check=True)
        return True
    except Exception:
        return False


def _container_running(name: str) -> bool:
    result = subprocess.run(
        ["docker", "inspect", "-f", "{{.State.Running}}", name],
        capture_output=True, text=True,
    )
    return result.returncode == 0 and result.stdout.strip() == "true"


pytestmark = pytest.mark.skipif(
    not _docker_available() or not _container_running(CONTAINER),
    reason=f"Docker 또는 {CONTAINER} 컨테이너가 없어 건너뜀 — "
           "`docker compose up -d --build timescaledb kafka streaming`로 먼저 띄워야 한다",
)


def _db_connect():
    return psycopg2.connect(
        host="localhost", port=5432, dbname="platform", user="platform", password="platform"
    )


def _wait_for_marker(timeout: float) -> str | None:
    """docker logs -f를 새로 따라가며 [recovery-window] 줄이 나타나는 순간 그 줄을 반환한다."""
    proc = subprocess.Popen(
        ["docker", "logs", "-f", "--tail", "0", CONTAINER],
        stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
        text=True, encoding="utf-8", errors="replace",
    )
    lines: queue.Queue[str] = queue.Queue()

    def reader():
        for line in proc.stdout:
            lines.put(line)

    thread = threading.Thread(target=reader, daemon=True)
    thread.start()

    deadline = time.monotonic() + timeout
    try:
        while time.monotonic() < deadline:
            try:
                line = lines.get(timeout=0.5)
            except queue.Empty:
                continue
            if MARKER in line:
                return line.strip()
        return None
    finally:
        proc.kill()


def test_kill_mid_batch_and_restart_loses_nothing_and_duplicates_nothing():
    asset_id = f"test-recovery-{uuid.uuid4().hex[:8]}"
    base = datetime.now(timezone.utc)
    readings = [
        {
            "assetId": asset_id,
            "assetType": "power_meter",
            "metric": "voltage",
            "value": 200.0 + i,
            "unit": "V",
            "eventTime": (base + timedelta(seconds=i)).strftime("%Y-%m-%dT%H:%M:%S.%f000Z"),
            "ingestTime": (base + timedelta(seconds=i)).strftime("%Y-%m-%dT%H:%M:%S.%f000Z"),
            "quality": "ok",
        }
        for i in range(N_READINGS)
    ]

    producer = KafkaProducer(
        bootstrap_servers="localhost:9094",
        value_serializer=lambda v: json.dumps(v).encode(),
    )
    for r in readings:
        producer.send("readings.raw", r)
    producer.flush()

    # 커밋 직후-체크포인트 갱신 전 창을 잡아 강제 kill한다 (절대 규칙 1/4 핵심 증명).
    marker_line = _wait_for_marker(timeout=30)
    assert marker_line, "커밋 마커를 못 봤다 — BATCH_ARTIFICIAL_DELAY_SECONDS가 0이거나 잡이 안 떠 있을 수 있음"
    print(f"\n[test] marker line: {marker_line}")

    subprocess.run(["docker", "kill", CONTAINER], capture_output=True)

    with _db_connect() as conn, conn.cursor() as cur:
        cur.execute("SELECT COUNT(*) FROM readings WHERE asset_id = %s", (asset_id,))
        count_right_after_kill = cur.fetchone()[0]
    print(f"[test] row count immediately after kill (before restart): {count_right_after_kill}")

    subprocess.run(["docker", "start", CONTAINER], capture_output=True)

    # 재시작 후 재처리가 끝날 시간을 준다.
    deadline = time.monotonic() + 60
    final_count = 0
    with _db_connect() as conn:
        while time.monotonic() < deadline:
            with conn.cursor() as cur:
                cur.execute("SELECT COUNT(*) FROM readings WHERE asset_id = %s", (asset_id,))
                final_count = cur.fetchone()[0]
            if final_count >= N_READINGS:
                break
            time.sleep(2)

        with conn.cursor() as cur:
            cur.execute(
                "SELECT COUNT(DISTINCT value) FROM readings WHERE asset_id = %s", (asset_id,)
            )
            distinct_values = cur.fetchone()[0]
            cur.execute("DELETE FROM readings WHERE asset_id = %s", (asset_id,))
        conn.commit()

    assert final_count == N_READINGS, (
        f"기대 {N_READINGS}행, 실제 {final_count}행 — 유실 또는 중복이 발생했다"
    )
    assert distinct_values == N_READINGS, "값이 중복되었거나 일부가 다른 값으로 덮어써졌다"
