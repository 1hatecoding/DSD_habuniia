import logging
from contextlib import asynccontextmanager

from fastapi import FastAPI
from pymongo import ReadPreference

from app.api.dependencies import close_redis_client
from app.api.routes import router as assignments_router
from app.core.mongo import close_mongo_client, get_database
from app.core.rabbitmq import rabbitmq_client

logging.basicConfig(level=logging.INFO)


@asynccontextmanager
async def lifespan(app: FastAPI):
    await rabbitmq_client.connect()
    yield
    await rabbitmq_client.close()
    await close_redis_client()
    close_mongo_client()


app = FastAPI(
    title="AntonTutorPlus — Assignments Service",
    version="1.0.0",
    lifespan=lifespan,
)


@app.get("/health", tags=["Health"])
async def health() -> dict[str, str]:
    db = get_database()
    await db.command("ping", read_preference=ReadPreference.PRIMARY_PREFERRED)
    return {"status": "ok", "service": "assignments-service"}


app.include_router(assignments_router)
