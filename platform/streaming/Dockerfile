FROM python:3.11-slim

RUN apt-get update \
    && apt-get install -y --no-install-recommends openjdk-21-jre-headless \
    && rm -rf /var/lib/apt/lists/*
ENV JAVA_HOME=/usr/lib/jvm/java-21-openjdk-amd64

COPY --from=ghcr.io/astral-sh/uv:0.11.15 /uv /usr/local/bin/uv

WORKDIR /app
COPY pyproject.toml uv.lock ./
COPY contracts ./contracts
COPY streaming ./streaming

RUN uv sync --frozen --no-editable --package platform-streaming

ENV PATH="/app/.venv/bin:${PATH}"
CMD ["python", "-m", "streaming.kafka_to_timescaledb"]
