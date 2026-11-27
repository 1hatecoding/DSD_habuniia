from __future__ import annotations

import json
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from app.repositories.activity_repository import ActivityRepository


@dataclass
class StudentProgressStats:
    student_id: str
    total_assigned: int
    total_submitted: int
    total_graded: int
    completion_rate: float
    average_score: float | None
    last_activity_at: datetime | None


class ActivityService:
    def __init__(self, repository: ActivityRepository) -> None:
        self._repo = repository

    @staticmethod
    def _parse_timestamp(raw: Any) -> datetime:
        if isinstance(raw, datetime):
            return raw
        if isinstance(raw, str):
            return datetime.fromisoformat(raw.replace("Z", "+00:00"))
        return datetime.now(timezone.utc)

    @staticmethod
    def calculate_progress(student_id: str, events: list[Any]) -> StudentProgressStats:
        """CQRS projection: compute student progress from the append-only event log."""
        if not events:
            return StudentProgressStats(
                student_id=student_id,
                total_assigned=0,
                total_submitted=0,
                total_graded=0,
                completion_rate=0.0,
                average_score=None,
                last_activity_at=None,
            )

        assignment_states: dict[str, dict[str, Any]] = {}
        # Process chronologically (oldest -> newest)
        ordered = sorted(events, key=lambda e: (e.occurred_at, e.id or 0))
        for ev in ordered:
            state = assignment_states.setdefault(
                ev.assignment_id,
                {"status": ev.status, "achieved_score": ev.achieved_score},
            )
            state["status"] = ev.status
            if ev.achieved_score is not None:
                state["achieved_score"] = ev.achieved_score

        total_assigned = len(assignment_states)
        total_submitted = sum(
            1 for s in assignment_states.values() if s["status"] in ("submitted", "graded")
        )
        total_graded = sum(
            1 for s in assignment_states.values() if s["status"] == "graded"
        )
        completion_rate = (
            round((total_submitted / total_assigned) * 100.0, 2) if total_assigned > 0 else 0.0
        )

        scores = [
            s["achieved_score"]
            for s in assignment_states.values()
            if s["achieved_score"] is not None
        ]
        average_score = round(sum(scores) / len(scores), 2) if scores else None
        last_activity_at = ordered[-1].occurred_at

        return StudentProgressStats(
            student_id=student_id,
            total_assigned=total_assigned,
            total_submitted=total_submitted,
            total_graded=total_graded,
            completion_rate=completion_rate,
            average_score=average_score,
            last_activity_at=last_activity_at,
        )

    async def handle_event(self, payload: dict[str, Any]) -> None:
        event_id = str(payload["event_id"])
        if await self._repo.event_exists(event_id):
            return

        occurred_at = self._parse_timestamp(payload.get("occurred_at"))
        student_id = str(payload["student_id"])

        await self._repo.save_event(
            event_id=event_id,
            event_type=str(payload["event_type"]),
            assignment_id=str(payload["assignment_id"]),
            student_id=student_id,
            topic=str(payload["topic"]),
            target_score=payload.get("target_score"),
            achieved_score=payload.get("achieved_score"),
            status=str(payload["status"]),
            payload_json=json.dumps(payload, default=str),
            occurred_at=occurred_at,
        )

        events = await self._repo.get_events_by_student(student_id)
        stats = self.calculate_progress(student_id, events)

        await self._repo.upsert_student_progress(
            student_id=student_id,
            total_assigned=stats.total_assigned,
            total_submitted=stats.total_submitted,
            total_graded=stats.total_graded,
            completion_rate=stats.completion_rate,
            average_score=stats.average_score,
            last_activity_at=stats.last_activity_at or occurred_at,
        )

    async def get_student_activity(self, student_id: str) -> tuple[StudentProgressStats, list[Any]]:
        events = await self._repo.get_events_by_student(student_id)
        progress = await self._repo.get_student_progress(student_id)

        if progress is not None:
            stats = StudentProgressStats(
                student_id=progress.student_id,
                total_assigned=progress.total_assigned,
                total_submitted=progress.total_submitted,
                total_graded=progress.total_graded,
                completion_rate=progress.completion_rate,
                average_score=progress.average_score,
                last_activity_at=progress.last_activity_at,
            )
        else:
            stats = self.calculate_progress(student_id, events)

        return stats, events
