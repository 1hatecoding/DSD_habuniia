import asyncio
from dataclasses import dataclass
from datetime import datetime, timezone

from tests.conftest import load_service_module


@dataclass
class FakeEventRecord:
    id: int
    event_id: str
    event_type: str
    assignment_id: str
    student_id: str
    topic: str
    target_score: int | None
    achieved_score: int | None
    status: str
    payload_json: str
    occurred_at: datetime


@dataclass
class FakeProgressRecord:
    student_id: str
    total_assigned: int
    total_submitted: int
    total_graded: int
    completion_rate: float
    average_score: float | None
    last_activity_at: datetime


class InMemoryActivityRepository:
    def __init__(self) -> None:
        self._events: list[FakeEventRecord] = []
        self._progress: dict[str, FakeProgressRecord] = {}
        self._next_id = 1

    async def event_exists(self, event_id: str) -> bool:
        return any(e.event_id == event_id for e in self._events)

    async def save_event(self, **kwargs) -> FakeEventRecord:
        record = FakeEventRecord(id=self._next_id, **kwargs)
        self._next_id += 1
        self._events.append(record)
        return record

    async def get_events_by_student(self, student_id: str) -> list[FakeEventRecord]:
        return [e for e in self._events if e.student_id == student_id]

    async def get_student_progress(self, student_id: str) -> FakeProgressRecord | None:
        return self._progress.get(student_id)

    async def upsert_student_progress(self, **kwargs) -> FakeProgressRecord:
        record = FakeProgressRecord(**kwargs)
        self._progress[record.student_id] = record
        return record


def test_activity_event_processing_and_cqrs_projection():
    act_mod = load_service_module("activity-service", "app.services.activity_service")

    async def scenario():
        repo = InMemoryActivityRepository()
        service = act_mod.ActivityService(repo)

        # Event 1: First assignment created
        await service.handle_event(
            {
                "event_id": "evt-1",
                "event_type": "AssignmentCreated",
                "assignment_id": "a1",
                "student_id": "student_oleg",
                "topic": "Quadratic Equations",
                "target_score": 85,
                "achieved_score": None,
                "status": "assigned",
                "occurred_at": datetime(2026, 11, 26, 10, 0, tzinfo=timezone.utc).isoformat(),
            }
        )

        # Event 2: Second assignment created
        await service.handle_event(
            {
                "event_id": "evt-2",
                "event_type": "AssignmentCreated",
                "assignment_id": "a2",
                "student_id": "student_oleg",
                "topic": "Integration",
                "target_score": 90,
                "achieved_score": None,
                "status": "assigned",
                "occurred_at": datetime(2026, 11, 26, 10, 5, tzinfo=timezone.utc).isoformat(),
            }
        )

        # Event 3: First assignment submitted
        await service.handle_event(
            {
                "event_id": "evt-3",
                "event_type": "AssignmentSubmitted",
                "assignment_id": "a1",
                "student_id": "student_oleg",
                "topic": "Quadratic Equations",
                "target_score": 85,
                "achieved_score": None,
                "status": "submitted",
                "occurred_at": datetime(2026, 11, 26, 11, 0, tzinfo=timezone.utc).isoformat(),
            }
        )

        # Duplicate event_id must be ignored (idempotency)
        await service.handle_event(
            {
                "event_id": "evt-3",
                "event_type": "AssignmentSubmitted",
                "assignment_id": "a1",
                "student_id": "student_oleg",
                "topic": "Quadratic Equations",
                "target_score": 85,
                "achieved_score": None,
                "status": "submitted",
                "occurred_at": datetime(2026, 11, 26, 11, 0, tzinfo=timezone.utc).isoformat(),
            }
        )

        # Event 4: First assignment graded
        await service.handle_event(
            {
                "event_id": "evt-4",
                "event_type": "AssignmentGraded",
                "assignment_id": "a1",
                "student_id": "student_oleg",
                "topic": "Quadratic Equations",
                "target_score": 85,
                "achieved_score": 92,
                "status": "graded",
                "occurred_at": datetime(2026, 11, 26, 12, 0, tzinfo=timezone.utc).isoformat(),
            }
        )

        stats, events = await service.get_student_activity("student_oleg")
        assert len(events) == 4
        assert stats.total_assigned == 2
        assert stats.total_submitted == 1
        assert stats.total_graded == 1
        assert stats.completion_rate == 50.0
        assert stats.average_score == 92.0

    asyncio.run(scenario())
