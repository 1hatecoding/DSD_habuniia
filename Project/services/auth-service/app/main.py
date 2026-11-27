from contextlib import asynccontextmanager

from fastapi import FastAPI, Request, Response
from sqlalchemy import text

from app.api.routes import router as auth_router
from app.core.config import settings
from app.core.database import Base, engine
from app.core.redis_client import close_redis_client, get_redis_client


@asynccontextmanager
async def lifespan(app: FastAPI):
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)
    yield
    await close_redis_client()
    await engine.dispose()


app = FastAPI(
    title="AntonTutorPlus — Auth Service",
    version="1.0.0",
    lifespan=lifespan,
)


@app.middleware("http")
async def add_instance_header(request: Request, call_next) -> Response:
    response = await call_next(request)
    response.headers["X-Handled-By"] = settings.instance_name
    return response


@app.get("/health", tags=["Health"])
async def health() -> dict[str, str]:
    async with engine.connect() as conn:
        await conn.execute(text("SELECT 1"))
    redis_client = get_redis_client()
    await redis_client.ping()
    return {"status": "ok", "service": "auth-service", "instance": settings.instance_name}


app.include_router(auth_router)
