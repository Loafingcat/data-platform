# monitoring

Prometheus 설정과 Grafana 대시보드 정의. 파이프라인 메트릭(수집 lag, 처리량,
dead-letter 수, 배치 성공률)과 데이터 품질 체크를 수집·시각화한다.

**구현 단계: S8** (ROADMAP 참고: 루트 `CLAUDE.md` 6절)

- S0에서는 compose에 포함하지 않음 (ADR-0001). S8에서 docker-compose.yml에 추가한다.
