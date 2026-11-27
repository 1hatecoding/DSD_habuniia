from datetime import datetime

from sqlalchemy import desc, select
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.database import ActivityEventModel, StudentProgressModel


class ActivityRepository:
    def __init__(self, session: AsyncSession) -> None:
        self._session = session

    async def event_exists(self, event_id: str) -> bool:
        result = await self._session.execute(
            select(ActivityEventModel.id).where(ActivityEventModel.event_id == event_id)
        )
        return result.scalar_one_or_none() is not None

    async def save_event(
        self,
        *,
        event_id: str,
        event_type: str,
        assignment_id: str,
        student_id: str,
        topic: str,
        target_score: int | None,
        achieved_score: int | None,
        status: str,
        payload_json: str,
        occurred_at: datetime,
    ) -> ActivityEventModel:
        event = ActivityEventModel(
            event_id=event_id,
            event_type=event_type,
            assignment_id=assignment_id,
            student_id=student_id,
            topic=topic,
            target_score=target_score,
            achieved_score=achieved_score,
            status=status,
            payload_json=payload_json,
            occurred_at=occurred_at,
        )
        self._session.add(event)
        await self._session.flush()
        return event

    async def get_events_by_student(self, student_id: str) -> list[ActivityEventModel]:
        result = await self._session.execute(
            select(ActivityEventModel)
            .where(ActivityEventModel.student_id == student_id)
            .order_by(desc(ActivityEventModel.occurred_at), desc(ActivityEventModel.id))
        )
        return list(result.scalars().all())

    async def get_student_progress(self, student_id: str) -> StudentProgressModel | None:
        result = await self._session.execute(
            select(StudentProgressModel).where(StudentProgressModel.student_id == student_id)
        )
        return result.scalar_one_or_none()

    async def upsert_student_progress(
        self,
        *,
        student_id: str,
        total_assigned: int,
        total_submitted: int,
        total_graded: int,
        completion_rate: float,
        average_score: float | None,
        last_activity_at: datetime,
    ) -> StudentProgressModel:
        progress = await self.get_student_progress(student_id)
        if progress is None:
            progress = StudentProgressModel(
                student_id=student_id,
                total_assigned=total_assigned,
                total_submitted=total_submitted,
                total_graded=total_graded,
                completion_rate=completion_rate,
                average_score=average_score,
                last_activity_at=last_activity_at,
            )
            self._session.add(progress)
        else:
            progress.total_assigned = total_assigned
            progress.total_submitted = total_submitted
            progress.total_graded = total_graded
            progress.completion_rate = completion_rate
            progress.average_score = average_score
            progress.last_activity_at = last_activity_at

        await self._session.commit()
        await self._session.refresh(progress)
        return progress
