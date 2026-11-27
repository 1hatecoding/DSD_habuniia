from datetime import datetime

from pydantic import BaseModel


class ActivityEventResponse(BaseModel):
    event_id: str
    event_type: str
    assignment_id: str
    student_id: str
    topic: str
    target_score: int | None = None
    achieved_score: int | None = None
    status: str
    occurred_at: datetime


class StudentProgressResponse(BaseModel):
    student_id: str
    total_assigned: int
    total_submitted: int
    total_graded: int
    completion_rate: float
    average_score: float | None = None
    last_activity_at: datetime | None = None


class StudentActivityResponse(BaseModel):
    student_id: str
    progress: StudentProgressResponse
    events: list[ActivityEventResponse]
