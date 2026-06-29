FROM python:3.11-slim
COPY --from=ghcr.io/astral-sh/uv:0.11.15 /uv /usr/local/bin/uv

WORKDIR /app
COPY pyproject.toml uv.lock ./
COPY contracts ./contracts
COPY simulator ./simulator

RUN uv sync --frozen --no-editable --package platform-simulator

ENV PATH="/app/.venv/bin:${PATH}"
CMD ["python", "-m", "simulator.main"]
