FROM python:3.11-slim

COPY --from=ghcr.io/astral-sh/uv:0.11.15 /uv /usr/local/bin/uv

WORKDIR /app
COPY pyproject.toml uv.lock ./
COPY contracts ./contracts
COPY api ./api

RUN uv sync --frozen --no-editable --package platform-api

ENV PATH="/app/.venv/bin:${PATH}"
CMD ["uvicorn", "api.main:app", "--host", "0.0.0.0", "--port", "8000"]
