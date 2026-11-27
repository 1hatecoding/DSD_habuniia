from fastapi import APIRouter, Depends, HTTPException, status

from app.api.dependencies import extract_bearer_token, get_auth_service
from app.api.schemas import (
    LoginRequest,
    LoginResponse,
    LogoutResponse,
    MeResponse,
    RegisterRequest,
    UserResponse,
)
from app.core.config import settings
from app.services.auth_service import (
    AuthService,
    InvalidCredentialsError,
    InvalidSessionError,
    UserAlreadyExistsError,
)

router = APIRouter(prefix="/auth", tags=["Authentication"])


@router.post("/register", response_model=UserResponse, status_code=status.HTTP_201_CREATED)
async def register(
    payload: RegisterRequest,
    auth_service: AuthService = Depends(get_auth_service),
) -> UserResponse:
    try:
        user = await auth_service.register(
            username=payload.username,
            password=payload.password,
            role=payload.role,
        )
    except UserAlreadyExistsError as exc:
        raise HTTPException(status_code=status.HTTP_409_CONFLICT, detail=str(exc)) from exc

    return UserResponse(id=user.id, username=user.username, role=user.role)


@router.post("/login", response_model=LoginResponse)
async def login(
    payload: LoginRequest,
    auth_service: AuthService = Depends(get_auth_service),
) -> LoginResponse:
    try:
        token, user = await auth_service.login(
            username=payload.username,
            password=payload.password,
        )
    except InvalidCredentialsError as exc:
        raise HTTPException(status_code=status.HTTP_401_UNAUTHORIZED, detail=str(exc)) from exc

    return LoginResponse(
        access_token=token,
        user=UserResponse(id=user.id, username=user.username, role=user.role),
        handled_by=settings.instance_name,
    )


@router.get("/me", response_model=MeResponse)
async def me(
    token: str = Depends(extract_bearer_token),
    auth_service: AuthService = Depends(get_auth_service),
) -> MeResponse:
    try:
        user = await auth_service.get_current_user(token)
    except InvalidSessionError as exc:
        raise HTTPException(status_code=status.HTTP_401_UNAUTHORIZED, detail=str(exc)) from exc

    return MeResponse(
        id=user.id,
        username=user.username,
        role=user.role,
        handled_by=settings.instance_name,
    )


@router.post("/logout", response_model=LogoutResponse)
async def logout(
    token: str = Depends(extract_bearer_token),
    auth_service: AuthService = Depends(get_auth_service),
) -> LogoutResponse:
    try:
        await auth_service.logout(token)
    except InvalidSessionError as exc:
        raise HTTPException(status_code=status.HTTP_401_UNAUTHORIZED, detail=str(exc)) from exc

    return LogoutResponse(
        message="Successfully logged out and session revoked",
        handled_by=settings.instance_name,
    )
