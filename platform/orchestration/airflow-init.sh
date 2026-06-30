#!/bin/bash
# airflow-init 컨테이너 진입점. docker-compose.yml의 command:에서 직접 멀티라인
# 문자열(쉘 인용 중첩)로 박아넣다가 YAML 들여쓰기 규칙을 어겨 파싱이 깨진 적이 있어
# 별도 스크립트 파일로 분리했다 — exec 폼(["bash", 경로])이면 쉘 따옴표 중첩이 전혀 없다.
set -euo pipefail

python - <<'PYEOF'
import os
import psycopg2

conn = psycopg2.connect(
    host="timescaledb",
    port=5432,
    dbname="postgres",
    user=os.environ["TIMESCALEDB_USER"],
    password=os.environ["TIMESCALEDB_PASSWORD"],
)
conn.autocommit = True
with conn.cursor() as cur:
    cur.execute("SELECT 1 FROM pg_database WHERE datname='airflow'")
    if not cur.fetchone():
        cur.execute("CREATE DATABASE airflow")
        print("airflow DB 생성됨")
    else:
        print("airflow DB 이미 존재")
conn.close()
PYEOF

airflow db migrate

airflow users create \
  --username admin \
  --firstname Admin \
  --lastname Admin \
  --role Admin \
  --email admin@example.com \
  --password admin || true
