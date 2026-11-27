import logging
from contextlib import asynccontextmanager

from fastapi import FastAPI
from sqlalchemy import text

from app.api.routes import router as activity_router
from app.core.database import AsyncSessionLocal, Base, engine
from app.repositories.activity_repository import ActivityRepository
from app.repositories.event_consumer import EventConsumer
from app.services.activity_service import ActivityService

logging.basicConfig(level=logging.INFO)


async def process_incoming_event(payload: dict) -> None:
    async with AsyncSessionLocal() as session:
        service = ActivityService(ActivityRepository(session))
        await service.handle_event(payload)


consumer = EventConsumer(message_handler=process_incoming_event)


@asynccontextmanager
async def lifespan(app: FastAPI):
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)
    await consumer.start()
    yield
    await consumer.stop()
    await engine.dispose()


app = FastAPI(
    title="AntonTutorPlus — Activity & Analytics Service",
    version="1.0.0",
    lifespan=lifespan,
)


@app.get("/health", tags=["Health"])
async def health() -> dict[str, str]:
    async with engine.connect() as conn:
        await conn.execute(text("SELECT 1"))
    return {"status": "ok", "service": "activity-service"}


app.include_router(activity_router)
