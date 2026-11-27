from __future__ import annotations

from datetime import datetime, timezone
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from app.repositories.assignment_repository import AssignmentRepository
    from app.repositories.event_publisher import EventPublisher


class AssignmentNotFoundError(Exception):
    pass


class InvalidStatusTransitionError(Exception):
    pass


class AssignmentService:
    def __init__(
        self,
        repository: AssignmentRepository,
        event_publisher: EventPublisher,
    ) -> None:
        self._repo = repository
        self._publisher = event_publisher

    async def create_assignment(
        self,
        student_id: str,
        tutor_id: str,
        topic: str,
        description: str,
        target_score: int,
        deadline: datetime,
    ) -> dict[str, Any]:
        now = datetime.now(timezone.utc)
        document = {
            "student_id": student_id,
            "tutor_id": tutor_id,
            "topic": topic,
            "description": description,
            "target_score": target_score,
            "deadline": deadline,
            "status": "assigned",
            "solution_text": None,
            "achieved_score": None,
            "feedback": None,
            "created_at": now,
            "submitted_at": None,
            "graded_at": None,
        }
        created = await self._repo.create(document)
        await self._publisher.publish_assignment_event("AssignmentCreated", created)
        return created

    async def list_assignments(
        self,
        student_id: str | None = None,
        status: str | None = None,
    ) -> list[dict[str, Any]]:
        return await self._repo.list_all(student_id=student_id, status=status)

    async def get_assignment(self, assignment_id: str) -> dict[str, Any]:
        assignment = await self._repo.get_by_id(assignment_id)
        if assignment is None:
            raise AssignmentNotFoundError(f"Assignment '{assignment_id}' not found")
        return assignment

    async def submit_assignment(
        self,
        assignment_id: str,
        solution_text: str,
    ) -> dict[str, Any]:
        existing = await self.get_assignment(assignment_id)
        if existing["status"] != "assigned":
            raise InvalidStatusTransitionError(
                f"Cannot submit assignment with status '{existing['status']}'"
            )

        updated = await self._repo.update_fields(
            assignment_id,
            {
                "status": "submitted",
                "solution_text": solution_text,
                "submitted_at": datetime.now(timezone.utc),
            },
        )
        if updated is None:
            raise AssignmentNotFoundError(f"Assignment '{assignment_id}' not found")

        await self._publisher.publish_assignment_event("AssignmentSubmitted", updated)
        return updated

    async def grade_assignment(
        self,
        assignment_id: str,
        achieved_score: int,
        feedback: str | None = None,
    ) -> dict[str, Any]:
        existing = await self.get_assignment(assignment_id)
        if existing["status"] != "submitted":
            raise InvalidStatusTransitionError(
                f"Cannot grade assignment with status '{existing['status']}' (must be 'submitted')"
            )

        updated = await self._repo.update_fields(
            assignment_id,
            {
                "status": "graded",
                "achieved_score": achieved_score,
                "feedback": feedback,
                "graded_at": datetime.now(timezone.utc),
            },
        )
        if updated is None:
            raise AssignmentNotFoundError(f"Assignment '{assignment_id}' not found")

        await self._publisher.publish_assignment_event("AssignmentGraded", updated)
        return updated
