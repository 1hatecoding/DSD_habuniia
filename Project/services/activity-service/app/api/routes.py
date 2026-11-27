from fastapi import APIRouter, Depends
from sqlalchemy.ext.asyncio import AsyncSession

from app.api.schemas import (
    ActivityEventResponse,
    StudentActivityResponse,
    StudentProgressResponse,
)
from app.core.database import get_db_session
from app.repositories.activity_repository import ActivityRepository
from app.services.activity_service import ActivityService

router = APIRouter(prefix="/activity", tags=["Activity & Analytics"])


def get_activity_service(db_session: AsyncSession = Depends(get_db_session)) -> ActivityService:
    return ActivityService(ActivityRepository(db_session))


@router.get("/{student_id}", response_model=StudentActivityResponse)
async def get_student_activity(
    student_id: str,
    service: ActivityService = Depends(get_activity_service),
) -> StudentActivityResponse:
    stats, events = await service.get_student_activity(student_id)
    return StudentActivityResponse(
        student_id=student_id,
        progress=StudentProgressResponse(
            student_id=stats.student_id,
            total_assigned=stats.total_assigned,
            total_submitted=stats.total_submitted,
            total_graded=stats.total_graded,
            completion_rate=stats.completion_rate,
            average_score=stats.average_score,
            last_activity_at=stats.last_activity_at,
        ),
        events=[
            ActivityEventResponse(
                event_id=ev.event_id,
                event_type=ev.event_type,
                assignment_id=ev.assignment_id,
                student_id=ev.student_id,
                topic=ev.topic,
                target_score=ev.target_score,
                achieved_score=ev.achieved_score,
                status=ev.status,
                occurred_at=ev.occurred_at,
            )
            for ev in events
        ],
    )
