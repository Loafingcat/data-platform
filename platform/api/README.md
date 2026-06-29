# api

FastAPI 기반 시계열 조회 API(설비별/기간별/집계, 페이지네이션·다운샘플링).
대시보드(Streamlit 또는 Grafana)와 연동.

**구현 단계: S7** (ROADMAP 참고: 루트 `CLAUDE.md` 6절)

- 입력: TimescaleDB, Parquet(DuckDB)
- 출력: REST API
- 비고: 수집기에 Java/Spring을 쓰지 않았다면 이 API를 Spring으로 만드는 선택지도 검토(균형 맞추기)
