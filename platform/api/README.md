# api

FastAPI 기반 시계열 조회 API(설비별/기간별/집계, 페이지네이션·다운샘플링).
Grafana 대시보드(`monitoring/grafana`)가 같은 TimescaleDB를 직접 조회하지만,
이 API는 외부 클라이언트(다른 서비스, 노트북, 추후 모바일/웹)를 위한 별도 진입점이다.

**구현 단계: S7 (완료)** (ROADMAP 참고: 루트 `CLAUDE.md` 6절)

언어 선택은 ADR-0010 참고: S2 수집기를 이미 Java/Spring으로 만들었으므로(ADR-0005),
이 API는 FastAPI(Python)로 균형을 맞춘다.

## 구조

```
api/
  src/api/
    main.py          # FastAPI 앱, lifespan에서 DB 커넥션 풀 관리
    db.py            # ThreadedConnectionPool
    downsample.py    # "nice interval" 버킷 폭 자동 선택
    validation.py    # contracts(ASSETS/METRIC_REGISTRY) 기반 검증 (404/400)
    queries.py       # 원시 SQL (keyset 페이지네이션, time_bucket 집계)
    schemas.py       # 응답 pydantic 모델
    routers/
      assets.py      # GET /assets, /assets/{asset_id}
      readings.py    # GET /readings, /readings/latest, /readings/aggregate
  tests/             # pytest (httpx TestClient, 실제 TimescaleDB 필요)
  Dockerfile
```

## 엔드포인트

| 메서드/경로 | 설명 |
|---|---|
| `GET /health` | 헬스체크 |
| `GET /assets` | 설비 목록 |
| `GET /assets/{asset_id}` | 설비 상세 (메트릭 목록 포함) — 없으면 404 |
| `GET /readings` | 원시 레코드 조회. `asset_id, metric, start, end, limit(≤5000), cursor` |
| `GET /readings/latest` | 최신값. `asset_id` 필수, `metric` 생략 시 전체 메트릭 |
| `GET /readings/aggregate` | `time_bucket` 집계(avg/min/max/count). `max_points(10~2000)`로 응답 크기 제어 |

`GET /readings`는 `next_cursor`를 응답에 담아 키셋(cursor) 페이지네이션을 한다 —
OFFSET을 쓰지 않는 이유는 ADR-0010 참고(대용량 시계열에서 뒤쪽 페이지일수록 앞 행을
다 스캔하게 되는 문제, 절대 규칙 6).

`GET /readings/aggregate`는 `(end-start)`와 `max_points`로 버킷 폭(초)을 자동으로 고른다
(1·5·10·30·60·300·600·900·1800·3600·21600·43200·86400·604800초 중 응답 점 개수가
`max_points`를 넘지 않는 가장 촘촘한 간격). 클라이언트가 버킷 폭을 직접 계산할 필요가 없다.

## 기동

```bash
# 전체 스택의 일부로
cd platform
make up

# API만 따로 (timescaledb가 먼저 healthy 상태여야 함)
docker compose -f deploy/docker-compose.yml --env-file deploy/.env up -d api
```

API: http://localhost:8000 (OpenAPI 문서: http://localhost:8000/docs)

## 테스트

```bash
cd platform
TIMESCALEDB_HOST=localhost uv run --no-editable pytest api/tests -v
```

실제 TimescaleDB 연결이 필요하다(없으면 자동 스킵). 검증 범위:

- 집계 정확성: 알려진 4개 점을 직접 계산한 avg/min/max/count와 비교(`test_readings_aggregate.py`)
- 페이지네이션: cursor로 전체 페이지를 순회해 중복·누락 없이 전체 행을 받는지(`test_readings_pagination.py`)
- 빈 구간/존재하지 않는 설비/메트릭, 시작≥종료 같은 경계 조건(`test_edge_cases.py`)

> 이 저장소는 한국어 Windows 경로(`금정산2-PC12`)에서 `uv sync`의 기본 editable 설치가
> `.pth` 파일에 UTF-8 경로를 직접 박아넣는데, `site.py`가 이를 시스템 코드페이지(cp949)로
> 잘못 디코딩해 **모든** `uv run` 호출이 깨지는 환경 특이 버그가 있다. `uv sync`는 항상
> `--all-packages --no-editable`로 실행한다.
