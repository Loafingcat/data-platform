"""Pushgateway 메트릭 푸시 헬퍼 (S8) — Airflow 배치 태스크, 데이터 품질 체크 잡 공용.

collector/streaming은 상시 실행되는 프로세스라 자기 안에 /metrics를 띄우고 Prometheus가
주기적으로 끌어가는 pull 모델이 자연스럽다. 반면 Airflow 태스크와 품질 체크 잡은 "실행되고
끝나는" 프로세스라 끌어갈 대상이 없다 — 끝나기 직전에 값을 Pushgateway로 밀어넣고,
Prometheus는 collector/streaming과 똑같은 방식으로 Pushgateway 하나만 스크레이프한다
(S8 설계 결정, ADR-0011).

주의(Pushgateway의 알려진 한계, 두 가지):
  1. 같은 job/grouping_key로 다시 push하면 이전 값을 "누적"하는 게 아니라 완전히
     덮어쓴다 — 그래서 실행 횟수를 누적하는 Counter는 push하지 않는다. 매번
     "가장 최근 실행 결과"를 Gauge로 push하고, 성공률은 Prometheus 쪽에서
     avg_over_time(batch_task_success[...])으로 시계열을 누적해 계산한다.
  2. push_to_gateway()는 PUT 요청이라 같은 job/grouping_key에 두 번 push하면
     "두 번째 push에 없는 메트릭"까지 그룹에서 통째로 사라진다(치환이지 병합이 아님).
     그래서 한 태스크가 보고할 메트릭은 반드시 한 번의 push_gauges() 호출에 모아서
     보내야 한다 — push_batch_result()의 extra 파라미터가 그 용도다.
"""

import logging
import os
import time

from prometheus_client import CollectorRegistry, Gauge, push_to_gateway

log = logging.getLogger(__name__)

PUSHGATEWAY_URL = os.environ.get("PUSHGATEWAY_URL", "localhost:9091")


def push_gauges(job: str, task_id: str, gauges: dict[str, tuple[str, float]]) -> None:
    """job/task_id 그룹 하나에 게이지 집합 전체를 한 번의 PUT으로 push한다.

    gauges: {메트릭 이름: (설명, 값)}. 한 그룹에 보낼 모든 메트릭을 반드시 한 호출에
    모아서 넘겨야 한다(클래스 docstring의 한계 2 참고).
    """
    registry = CollectorRegistry()
    for name, (help_text, value) in gauges.items():
        Gauge(name, help_text, registry=registry).set(value)

    try:
        push_to_gateway(
            PUSHGATEWAY_URL, job=job, grouping_key={"task_id": task_id}, registry=registry
        )
    except Exception as e:  # noqa: BLE001 - 메트릭 푸시 실패가 배치 잡을 죽이면 안 됨
        log.warning("[metrics] Pushgateway 푸시 실패(무시): %s", e)


def push_batch_result(
    job: str,
    task_id: str,
    *,
    success: bool,
    row_count: float | None = None,
    elapsed_s: float | None = None,
    extra: dict[str, tuple[str, float]] | None = None,
) -> None:
    """배치 태스크 1회 실행 결과를 Pushgateway에 기록한다.

    extra로 태스크 고유 메트릭(예: 품질 체크의 결측/이상치/지연 건수)을 같이 넘기면
    같은 push 호출에 합쳐 보낸다 — 따로따로 push하면 두 번째 호출이 첫 번째 결과를
    지워버린다(PUT 치환).
    """
    gauges: dict[str, tuple[str, float]] = {
        "batch_task_success": ("가장 최근 실행 성공 여부 (1=성공, 0=실패)", 1 if success else 0),
        "batch_task_last_run_timestamp_seconds": (
            "가장 최근 실행이 끝난 시각(unix epoch) — staleness 알림용",
            time.time(),
        ),
    }
    if row_count is not None:
        gauges["batch_task_row_count"] = ("가장 최근 실행이 처리한 행 수", row_count)
    if elapsed_s is not None:
        gauges["batch_task_duration_seconds"] = ("가장 최근 실행 소요 시간(초)", elapsed_s)
    if extra:
        gauges.update(extra)

    push_gauges(job, task_id, gauges)
