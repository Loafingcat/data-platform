from contextlib import asynccontextmanager

from fastapi import FastAPI

from api.db import close_pool, init_pool
from api.routers import assets, readings


@asynccontextmanager
async def lifespan(app: FastAPI):
    init_pool()
    yield
    close_pool()


app = FastAPI(
    title="Industrial Timeseries Data API",
    description="설비/계측 시계열 조회 API (S7) — 페이지네이션 및 자동 다운샘플링 지원.",
    version="0.1.0",
    lifespan=lifespan,
)

app.include_router(assets.router)
app.include_router(readings.router)


@app.get("/health")
def health() -> dict:
    return {"status": "ok"}
