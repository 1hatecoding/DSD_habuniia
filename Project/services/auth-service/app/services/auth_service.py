from __future__ import annotations

import uuid
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any

import bcrypt

if TYPE_CHECKING:
    from app.repositories.session_repository import SessionRepository
    from app.repositories.user_repository import UserRepository


class UserAlreadyExistsError(Exception):
    pass


class InvalidCredentialsError(Exception):
    pass


class InvalidSessionError(Exception):
    pass


@dataclass
class AuthUser:
    id: int
    username: str
    role: str


class AuthService:
    def __init__(
        self,
        user_repo: UserRepository,
        session_repo: SessionRepository,
        session_ttl_seconds: int = 86400,
    ) -> None:
        self._user_repo = user_repo
        self._session_repo = session_repo
        self._session_ttl_seconds = session_ttl_seconds

    @staticmethod
    def hash_password(password: str) -> str:
        return bcrypt.hashpw(password.encode("utf-8"), bcrypt.gensalt()).decode("utf-8")

    @staticmethod
    def verify_password(password: str, password_hash: str) -> bool:
        return bcrypt.checkpw(password.encode("utf-8"), password_hash.encode("utf-8"))

    async def register(self, username: str, password: str, role: str) -> AuthUser:
        existing = await self._user_repo.get_by_username(username)
        if existing is not None:
            raise UserAlreadyExistsError(f"Username '{username}' is already taken")

        password_hash = self.hash_password(password)
        user = await self._user_repo.create(
            username=username,
            role=role,
            password_hash=password_hash,
        )
        return AuthUser(id=user.id, username=user.username, role=user.role)

    async def login(self, username: str, password: str) -> tuple[str, AuthUser]:
        user = await self._user_repo.get_by_username(username)
        if user is None or not self.verify_password(password, user.password_hash):
            raise InvalidCredentialsError("Invalid username or password")

        token = str(uuid.uuid4())
        session_payload: dict[str, Any] = {
            "user_id": user.id,
            "username": user.username,
            "role": user.role,
        }
        await self._session_repo.save_session(
            token=token,
            payload=session_payload,
            ttl_seconds=self._session_ttl_seconds,
        )
        return token, AuthUser(id=user.id, username=user.username, role=user.role)

    async def get_current_user(self, token: str) -> AuthUser:
        session_data = await self._session_repo.get_session(token)
        if session_data is None:
            raise InvalidSessionError("Session token is invalid or expired")

        return AuthUser(
            id=int(session_data["user_id"]),
            username=str(session_data["username"]),
            role=str(session_data["role"]),
        )

    async def logout(self, token: str) -> None:
        deleted = await self._session_repo.delete_session(token)
        if not deleted:
            raise InvalidSessionError("Session token is invalid or already revoked")
