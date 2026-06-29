# orchestration

Apache Airflow DAGs. batch 파이프라인을 일/시간 단위로 스케줄링하고
실패 재시도, 백필, 태스크 간 의존성을 관리한다.

**구현 단계: S6** (ROADMAP 참고: 루트 `CLAUDE.md` 6절)

- 입력: batch 모듈의 잡
- 핵심 설계 포인트: 각 태스크의 처리/실패 건수·소요시간 로깅, DAG 멱등성
