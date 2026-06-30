# S6: Airflow 커스텀 이미지
# apache/airflow 기본 이미지에 platform-contracts + platform-batch 의존성을 추가한다.
# Build context: platform/ 루트 (docker-compose.yml에서 context: .. 로 지정)

FROM apache/airflow:2.10.4-python3.11

# Airflow 이미지는 USER airflow로 전환된 상태로 시작한다(보안 모범사례 — pip를
# root로 돌리는 것 자체를 base 이미지가 막는다). 그래서 COPY도 airflow 소유로 떨궈야
# 한다 — 기본 COPY는 root 소유라, 이후 RUN(rm -rf, airflow 유저)이 그 파일을
# 지우지 못해 빌드가 깨진 적이 있다(--chown으로 해결).
# pyproject.toml의 hatchling 빌드를 위해 contracts/batch 소스만 복사
# .dockerignore에 의해 .venv/, __pycache__/, tests/ 는 제외됨

COPY --chown=airflow:0 contracts/ /tmp/platform-contracts/
COPY --chown=airflow:0 batch/ /tmp/platform-batch/

# platform-contracts 먼저 설치 (platform-batch가 의존함)
RUN pip install --no-cache-dir /tmp/platform-contracts && \
    pip install --no-cache-dir /tmp/platform-batch && \
    rm -rf /tmp/platform-contracts /tmp/platform-batch

COPY --chown=airflow:0 orchestration/airflow-init.sh /opt/airflow/airflow-init.sh
RUN chmod +x /opt/airflow/airflow-init.sh

# S9: DAG/플러그인을 이미지에 bake. docker-compose는 호스트 bind-mount로 즉시
# 반영되는 편의를 우선해 이 COPY 결과를 volumes로 덮어쓰지만, k8s에는 호스트
# 마운트가 없으므로 이미지 안의 사본이 실제로 쓰이는 원본이 된다(ADR-0012).
COPY --chown=airflow:0 orchestration/dags/ /opt/airflow/dags/
COPY --chown=airflow:0 orchestration/plugins/ /opt/airflow/plugins/
