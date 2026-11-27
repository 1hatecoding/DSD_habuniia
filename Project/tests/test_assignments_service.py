import asyncio
from datetime import datetime, timezone

import pytest

from tests.conftest import load_service_module


class InMemoryAssignmentRepository:
    def __init__(self, read_only: bool = False) -> None:
        self._items: dict[str, dict] = {}
        self._counter = 1
        self.read_only = read_only

    async def create(self, document: dict) -> dict:
        if self.read_only:
            repo_mod = load_service_module(
                "assignments-service", "app.repositories.assignment_repository"
            )
            raise repo_mod.DatabaseReadOnlyQuorumError("Quorum lost")
        doc = dict(document)
        doc_id = f"66000000000000000000000{self._counter}"
        self._counter += 1
        doc["id"] = doc_id
        self._items[doc_id] = doc
        return doc

    async def list_all(self, student_id: str | None = None, status: str | None = None) -> list[dict]:
        items = list(self._items.values())
        if student_id is not None:
            items = [i for i in items if i["student_id"] == student_id]
        if status is not None:
            items = [i for i in items if i["status"] == status]
        return items

    async def get_by_id(self, assignment_id: str) -> dict | None:
        return self._items.get(assignment_id)

    async def update_fields(self, assignment_id: str, update_data: dict) -> dict | None:
        if self.read_only:
            repo_mod = load_service_module(
                "assignments-service", "app.repositories.assignment_repository"
            )
            raise repo_mod.DatabaseReadOnlyQuorumError("Quorum lost")
        if assignment_id not in self._items:
            return None
        self._items[assignment_id].update(update_data)
        return self._items[assignment_id]


class SpyEventPublisher:
    def __init__(self) -> None:
        self.events: list[tuple[str, dict]] = []

    async def publish_assignment_event(self, event_type: str, assignment: dict) -> None:
        self.events.append((event_type, dict(assignment)))


def test_assignment_lifecycle_and_quorum_read_only():
    svc_mod = load_service_module("assignments-service", "app.services.assignment_service")
    repo_mod = load_service_module("assignments-service", "app.repositories.assignment_repository")

    async def scenario():
        repo = InMemoryAssignmentRepository()
        publisher = SpyEventPublisher()
        service = svc_mod.AssignmentService(repo, publisher)

        created = await service.create_assignment(
            student_id="student_oleg",
            tutor_id="anton_tutor",
            topic="Quadratic Equations",
            description="Complete worksheet #4",
            target_score=90,
            deadline=datetime(2026, 12, 20, 18, 0, tzinfo=timezone.utc),
        )
        assert created["status"] == "assigned"
        assert publisher.events[-1][0] == "AssignmentCreated"

        submitted = await service.submit_assignment(created["id"], "x1=2, x2=-5")
        assert submitted["status"] == "submitted"
        assert publisher.events[-1][0] == "AssignmentSubmitted"

        # Submitting twice is rejected
        with pytest.raises(svc_mod.InvalidStatusTransitionError):
            await service.submit_assignment(created["id"], "duplicate")

        graded = await service.grade_assignment(created["id"], achieved_score=95, feedback="Great!")
        assert graded["status"] == "graded"
        assert graded["achieved_score"] == 95
        assert publisher.events[-1][0] == "AssignmentGraded"

        # Simulate MongoDB quorum loss: reads still succeed, writes fail with DatabaseReadOnlyQuorumError
        repo.read_only = True
        items = await service.list_assignments(student_id="student_oleg")
        assert len(items) == 1

        with pytest.raises(repo_mod.DatabaseReadOnlyQuorumError):
            await service.create_assignment(
                student_id="student_oleg",
                tutor_id="anton_tutor",
                topic="Trigonometry",
                description="Sine & Cosine rules",
                target_score=85,
                deadline=datetime(2026, 12, 25, 18, 0, tzinfo=timezone.utc),
            )

    asyncio.run(scenario())
