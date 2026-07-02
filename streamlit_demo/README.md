# Streamlit Cloud 데모

이 디렉터리는 `Industrial Timeseries Data Platform`을 포트폴리오/데모 영상용으로 보여주기 위한 Streamlit 앱입니다.

기본 화면은 한국어이며, 사이드바에서 `한국어 / English`를 전환할 수 있습니다.

## 동작 모드

- `데모 데이터`: Streamlit Cloud에서 단독 실행됩니다. Kafka, TimescaleDB, Docker Compose 없이 생성된 센서 데이터로 파이프라인 화면을 보여줍니다.
- `라이브 API`: 로컬에서 전체 플랫폼 스택이 실행 중일 때 `FastAPI` 서버를 호출해 실제 최신 센서값을 보여줍니다.

Streamlit Cloud는 사용자의 로컬 Docker 네트워크에 접근할 수 없으므로, 공개 배포 링크에서는 `데모 데이터` 모드를 사용하는 것이 기본입니다.

## 로컬 실행

```bash
cd streamlit_demo
streamlit run streamlit_app.py
```

이미 이 저장소의 `uv` 환경을 사용하고 있다면 다음처럼 실행할 수도 있습니다.

```bash
uv --cache-dir .uv-cache run --no-project --with streamlit --with pandas --with requests streamlit run streamlit_demo/streamlit_app.py
```

## 라이브 API 모드

먼저 전체 플랫폼을 실행합니다.

```bash
make up
```

그 다음 Streamlit 사이드바에서 데이터 소스를 `라이브 API`로 바꾸고 FastAPI 주소를 입력합니다.

```text
http://localhost:8000
```

## Streamlit Cloud 배포

1. 이 저장소를 GitHub에 push합니다.
2. Streamlit Cloud에서 새 앱을 생성합니다.
3. 앱 파일 경로를 다음으로 지정합니다.

```text
streamlit_demo/streamlit_app.py
```

4. 의존성은 아래 파일에서 자동 설치됩니다.

```text
streamlit_demo/requirements.txt
```

## 데모 영상 추천 흐름

1. Streamlit 메인 화면에서 파이프라인과 실시간 센서 추이를 보여줍니다.
2. 데이터 소스, 설비 수, 최신 센서값, 저장된 행 수 지표를 설명합니다.
3. `이 화면이 보여주는 것` 섹션에서 멱등 적재, dead-letter, Lakehouse, 운영 모니터링 구성을 짚습니다.
4. 필요하면 로컬 환경에서 Swagger, Grafana, Airflow, Prometheus 화면을 짧게 이어서 보여줍니다.
