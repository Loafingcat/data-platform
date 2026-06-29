# Architecture Decision Records (ADR)

각 결정은 날짜, 배경(context), 결정(decision), 트레이드오프(consequences)를 남긴다.
변경이 필요하면 기존 ADR을 수정하지 않고 새 ADR로 superseded 처리한다.

---

## ADR-0001: S0 docker-compose 범위는 핵심 데이터 계층만

- **날짜:** 2026-06-29
- **배경:** S0의 목표는 "헬스체크 가능한 빈 서비스들"이다. Airflow/Prometheus/Grafana를
  처음부터 띄우면 무거워지고, 아직 이 단계들에서 검증할 로직이 없다.
- **결정:** S0 compose에는 TimescaleDB, Kafka, MinIO, MongoDB만 포함한다.
  Airflow는 S6(오케스트레이션), Prometheus/Grafana는 S8(모니터링)에서 docker-compose.yml에
  서비스로 추가한다.
- **트레이드오프:** 매 단계마다 compose 파일을 갱신해야 하지만, 각 단계가 독립적으로
  "왜 이 서비스가 지금 필요한가"를 설명할 수 있게 된다(CLAUDE.md 3절 "한 번에 한 단계" 원칙과 부합).

## ADR-0002: MongoDB는 S0부터 포함 (선택 항목 조기 확정)

- **날짜:** 2026-06-29
- **배경:** CLAUDE.md 1절에서 MongoDB는 "(선택)"으로 표시되어 있다. 설비 메타데이터/이벤트
  저장에 쓰일 가능성이 높다.
- **결정:** 필요 시점(S1~S2)에 다시 판단하는 대신, S0부터 compose에 포함해 인프라를
  미리 확정한다.
- **트레이드오프:** 사용하지 않을 경우 불필요한 컨테이너가 떠 있게 되지만, 로컬 환경에서
  리소스 비용이 크지 않고, 이후 단계에서 인프라 추가로 인한 재검증 비용을 줄인다.

## ADR-0003: Kafka는 단일 브로커 KRaft 모드 (Zookeeper 미사용)

- **날짜:** 2026-06-29
- **배경:** 로컬 개발 환경에서 Zookeeper까지 별도로 띄우는 것은 S0 단계의 복잡도를
  불필요하게 높인다. Kafka 3.x부터 KRaft 모드가 production-ready로 간주된다.
- **결정:** `apache/kafka:3.8.0` 이미지를 KRaft 모드(단일 노드, broker+controller 역할 겸용)로
  구성한다.
- **트레이드오프:** 실제 운영 환경의 멀티 브로커 리밸런싱 시나리오(S10 장애 주입)를 그대로
  재현하기엔 단일 브로커라는 제약이 있다. 필요 시 S10에서 브로커 수를 늘려 재구성한다.

## 미결 항목 (다음 단계에서 결정 필요)

- **S2:** 수집기 언어 선택 (Python vs Java/Spring Boot) — 사용자 승인 후 ADR-0004로 기록.
- **S1:** 샘플링 주기, 보존 기간, 집계 단위 등 도메인 규칙 — 사용자에게 질문 후 확정.
