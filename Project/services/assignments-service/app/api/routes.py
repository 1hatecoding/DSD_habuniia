from typing import Any

from fastapi import APIRouter, Depends, HTTPException, Query, status

from app.api.dependencies import get_assignment_service, optional_current_user
from app.api.schemas import (
    AssignmentResponse,
    CreateAssignmentRequest,
    GradeAssignmentRequest,
    SubmitAssignmentRequest,
)
from app.repositories.assignment_repository import (
    DatabaseReadOnlyQuorumError,
    InvalidAssignmentIdError,
)
from app.services.assignment_service import (
    AssignmentNotFoundError,
    AssignmentService,
    InvalidStatusTransitionError,
)

router = APIRouter(prefix="/assignments", tags=["Assignments"])


@router.post("", response_model=AssignmentResponse, status_code=status.HTTP_201_CREATED)
async def create_assignment(
    payload: CreateAssignmentRequest,
    current_user: dict[str, Any] | None = Depends(optional_current_user),
    service: AssignmentService = Depends(get_assignment_service),
) -> AssignmentResponse:
    tutor_id = str(current_user["username"]) if current_user and current_user.get("role") == "tutor" else payload.tutor_id
    try:
        created = await service.create_assignment(
            student_id=payload.student_id,
            tutor_id=tutor_id,
            topic=payload.topic,
            description=payload.description,
            target_score=payload.target_score,
            deadline=payload.deadline,
        )
    except DatabaseReadOnlyQuorumError as exc:
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail=str(exc),
        ) from exc

    return AssignmentResponse(**created)


@router.get("", response_model=list[AssignmentResponse])
async def list_assignments(
    student_id: str | None = Query(default=None),
    assignment_status: str | None = Query(default=None, alias="status"),
    _current_user: dict[str, Any] | None = Depends(optional_current_user),
    service: AssignmentService = Depends(get_assignment_service),
) -> list[AssignmentResponse]:
    items = await service.list_assignments(student_id=student_id, status=assignment_status)
    return [AssignmentResponse(**item) for item in items]


@router.get("/{assignment_id}", response_model=AssignmentResponse)
async def get_assignment(
    assignment_id: str,
    _current_user: dict[str, Any] | None = Depends(optional_current_user),
    service: AssignmentService = Depends(get_assignment_service),
) -> AssignmentResponse:
    try:
        item = await service.get_assignment(assignment_id)
    except InvalidAssignmentIdError as exc:
        raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail=str(exc)) from exc
    except AssignmentNotFoundError as exc:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail=str(exc)) from exc

    return AssignmentResponse(**item)


@router.patch("/{assignment_id}/submit", response_model=AssignmentResponse)
async def submit_assignment(
    assignment_id: str,
    payload: SubmitAssignmentRequest,
    _current_user: dict[str, Any] | None = Depends(optional_current_user),
    service: AssignmentService = Depends(get_assignment_service),
) -> AssignmentResponse:
    try:
        updated = await service.submit_assignment(
            assignment_id=assignment_id,
            solution_text=payload.solution_text,
        )
    except InvalidAssignmentIdError as exc:
        raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail=str(exc)) from exc
    except AssignmentNotFoundError as exc:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail=str(exc)) from exc
    except InvalidStatusTransitionError as exc:
        raise HTTPException(status_code=status.HTTP_409_CONFLICT, detail=str(exc)) from exc
    except DatabaseReadOnlyQuorumError as exc:
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail=str(exc),
        ) from exc

    return AssignmentResponse(**updated)


@router.patch("/{assignment_id}/grade", response_model=AssignmentResponse)
async def grade_assignment(
    assignment_id: str,
    payload: GradeAssignmentRequest,
    _current_user: dict[str, Any] | None = Depends(optional_current_user),
    service: AssignmentService = Depends(get_assignment_service),
) -> AssignmentResponse:
    try:
        updated = await service.grade_assignment(
            assignment_id=assignment_id,
            achieved_score=payload.achieved_score,
            feedback=payload.feedback,
        )
    except InvalidAssignmentIdError as exc:
        raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail=str(exc)) from exc
    except AssignmentNotFoundError as exc:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail=str(exc)) from exc
    except InvalidStatusTransitionError as exc:
        raise HTTPException(status_code=status.HTTP_409_CONFLICT, detail=str(exc)) from exc
    except DatabaseReadOnlyQuorumError as exc:
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail=str(exc),
        ) from exc

    return AssignmentResponse(**updated)
