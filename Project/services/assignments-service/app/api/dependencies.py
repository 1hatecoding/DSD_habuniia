import json
from typing import Any

from fastapi import Depends, HTTPException, status
from fastapi.security import HTTPAuthorizationCredentials, HTTPBearer
from redis.asyncio import Redis

from app.core.config import settings
from app.core.mongo import get_assignments_collection
from app.core.rabbitmq import rabbitmq_client
from app.repositories.assignment_repository import AssignmentRepository
from app.repositories.event_publisher import EventPublisher
from app.services.assignment_service import AssignmentService

bearer_scheme = HTTPBearer(auto_error=False)
_redis_client: Redis | None = None


def get_redis_client() -> Redis:
    global _redis_client
    if _redis_client is None:
        _redis_client = Redis.from_url(settings.redis_url, decode_responses=True)
    return _redis_client


async def close_redis_client() -> None:
    global _redis_client
    if _redis_client is not None:
        await _redis_client.aclose()
        _redis_client = None


async def optional_current_user(
    credentials: HTTPAuthorizationCredentials | None = Depends(bearer_scheme),
) -> dict[str, Any] | None:
    """Validates Bearer token against shared Redis session store when provided."""
    if credentials is None:
        return None

    token = credentials.credentials
    raw = await get_redis_client().get(f"session:{token}")
    if raw is None:
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="Session token is invalid or expired",
        )
    return json.loads(raw)


def get_assignment_service() -> AssignmentService:
    repo = AssignmentRepository(get_assignments_collection())
    publisher = EventPublisher(rabbitmq_client)
    return AssignmentService(repository=repo, event_publisher=publisher)
