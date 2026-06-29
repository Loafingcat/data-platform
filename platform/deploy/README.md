# deploy

Docker / Docker Compose 로컬 스택과 (S9부터) Kubernetes 매니페스트/Helm.

- `docker-compose.yml`: S0 핵심 데이터 계층(TimescaleDB, Kafka, MinIO, MongoDB).
  Airflow/Prometheus/Grafana는 S6/S8에서 이 파일에 서비스로 추가된다.
- `.env.example`: 포트/자격증명 기본값. 로컬에서 `.env`로 복사해 사용.
- 각 서비스별 `Dockerfile.*`는 해당 모듈이 구현되는 단계(S1~S7)에서 추가.
