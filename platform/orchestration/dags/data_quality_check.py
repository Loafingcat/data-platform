"""S8 — 운영 데이터 품질 점검 DAG.

batch.quality_check.run()을 주기적으로 실행해 최근 적재된 readings에서 결측 구간·
이상치·지연 도착을 탐지한다. lakehouse_daily(일배치, 전날치 재처리)와는 목적이 달라
별도 DAG로 분리했다 — 이쪽은 "방금 들어온 데이터가 정상인가"를 짧은 주기로 보는
운영 모니터링이고, lakehouse_daily는 Lakehouse 적재 자체가 본업이다.

탐지만 한다 — 자동 정정 없음(ADR-0011). 발견 건수는 로그/웹훅으로 알리고
Pushgateway로 Prometheus에 노출해 Grafana에서 추이를 본다.

스케줄: 10분마다. 결측 임계값(3초)·지연 임계값(30초) 대비 점검 주기가 충분히 촘촘해야
"방금 일어난 결측"을 다음 점검에서 곧바로 잡아낼 수 있다.
"""

import logging
from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.python import PythonOperator

log = logging.getLogger(__name__)


def _run_quality_check(**kwargs):
    from batch.quality_check import run

    result = run()
    ti = kwargs["ti"]
    ti.xcom_push(key="n_gaps", value=result["n_gaps"])
    ti.xcom_push(key="n_outliers", value=result["n_outliers"])
    ti.xcom_push(key="n_late", value=result["n_late"])
    return result


default_args = {
    "owner": "data-platform",
    "retries": 1,
    "retry_delay": timedelta(minutes=1),
    "depends_on_past": False,
    "email_on_failure": False,
    "email_on_retry": False,
}

with DAG(
    dag_id="data_quality_check",
    description="S8 운영 데이터 품질 점검: 최근 readings의 결측/이상치/지연 도착 탐지(자동 정정 없음)",
    schedule="*/10 * * * *",   # 10분마다
    start_date=datetime(2026, 6, 23),
    catchup=False,              # 운영 모니터링이라 과거 구간 백필은 의미 없음 -- 항상 "지금"만 본다
    max_active_runs=1,
    default_args=default_args,
    tags=["s8", "data-quality", "monitoring"],
) as dag:

    quality_check = PythonOperator(
        task_id="quality_check",
        python_callable=_run_quality_check,
        doc_md=(
            "최근 30분 readings를 결측(>3s)/이상치(IQR 1.5x)/지연 도착(>30s) 기준으로 점검. "
            "탐지만 하고 정정하지 않는다 -- ADR-0011."
        ),
    )
