from datetime import datetime
from typing import Literal

from pydantic import BaseModel, Field


class CreateAssignmentRequest(BaseModel):
    student_id: str = Field(..., min_length=1, max_length=64, examples=["student-1"])
    tutor_id: str = Field(default="tutor-1", min_length=1, max_length=64, examples=["tutor-anton"])
    topic: str = Field(..., min_length=2, max_length=255, examples=["Quadratic Equations"])
    description: str = Field(
        default="",
        max_length=2000,
        examples=["Solve exercises 1-10 from GCSE Higher Paper 2"],
    )
    target_score: int = Field(..., ge=1, le=100, examples=[85])
    deadline: datetime = Field(..., examples=["2026-12-15T18:00:00Z"])


class SubmitAssignmentRequest(BaseModel):
    solution_text: str = Field(
        ...,
        min_length=1,
        max_length=5000,
        examples=["x1 = 3, x2 = -2; completed all 10 quadratic problems."],
    )


class GradeAssignmentRequest(BaseModel):
    achieved_score: int = Field(..., ge=0, le=100, examples=[92])
    feedback: str | None = Field(
        default=None,
        max_length=2000,
        examples=["Excellent factoring work!"],
    )


class AssignmentResponse(BaseModel):
    id: str
    student_id: str
    tutor_id: str
    topic: str
    description: str
    target_score: int
    deadline: datetime
    status: Literal["assigned", "submitted", "graded"]
    solution_text: str | None = None
    achieved_score: int | None = None
    feedback: str | None = None
    created_at: datetime
    submitted_at: datetime | None = None
    graded_at: datetime | None = None
