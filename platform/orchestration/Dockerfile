# S6: Airflow 커스텀 이미지
# apache/airflow 기본 이미지에 platform-contracts + platform-batch 의존성을 추가한다.
# Build context: platform/ 루트 (docker-compose.yml에서 context: .. 로 지정)

FROM apache/airflow:2.10.4-python3.11

# Airflow 이미지는 airflow 유저로 실행되므로 USER 변경 불필요
# pyproject.toml의 hatchling 빌드를 위해 contracts/batch 소스만 복사
# .dockerignore에 의해 .venv/, __pycache__/, tests/ 는 제외됨

COPY contracts/ /tmp/platform-contracts/
COPY batch/ /tmp/platform-batch/

# platform-contracts 먼저 설치 (platform-batch가 의존함)
RUN pip install --no-cache-dir /tmp/platform-contracts && \
    pip install --no-cache-dir /tmp/platform-batch && \
    rm -rf /tmp/platform-contracts /tmp/platform-batch
