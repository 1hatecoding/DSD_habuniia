import asyncio
from dataclasses import dataclass

import pytest

from tests.conftest import load_service_module


@dataclass
class FakeUserModel:
    id: int
    username: str
    role: str
    password_hash: str


class InMemoryUserRepository:
    def __init__(self) -> None:
        self._users: dict[str, FakeUserModel] = {}
        self._next_id = 1

    async def get_by_username(self, username: str) -> FakeUserModel | None:
        return self._users.get(username)

    async def create(self, username: str, role: str, password_hash: str) -> FakeUserModel:
        user = FakeUserModel(
            id=self._next_id,
            username=username,
            role=role,
            password_hash=password_hash,
        )
        self._next_id += 1
        self._users[username] = user
        return user


class InMemorySessionRepository:
    def __init__(self) -> None:
        self._sessions: dict[str, dict] = {}

    async def save_session(self, token: str, payload: dict, ttl_seconds: int) -> None:
        self._sessions[token] = payload

    async def get_session(self, token: str) -> dict | None:
        return self._sessions.get(token)

    async def delete_session(self, token: str) -> bool:
        return self._sessions.pop(token, None) is not None


def test_register_login_me_and_logout_flow():
    auth_mod = load_service_module("auth-service", "app.services.auth_service")

    async def scenario():
        user_repo = InMemoryUserRepository()
        session_repo = InMemorySessionRepository()
        service = auth_mod.AuthService(user_repo, session_repo, session_ttl_seconds=3600)

        # Register tutor
        registered = await service.register("anton_tutor", "secret123", "tutor")
        assert registered.username == "anton_tutor"
        assert registered.role == "tutor"

        # Duplicate registration fails
        with pytest.raises(auth_mod.UserAlreadyExistsError):
            await service.register("anton_tutor", "secret123", "tutor")

        # Wrong password fails
        with pytest.raises(auth_mod.InvalidCredentialsError):
            await service.login("anton_tutor", "wrong_pass")

        # Valid login stores session in distributed cache (simulated Redis)
        token, logged_in_user = await service.login("anton_tutor", "secret123")
        assert token
        assert logged_in_user.id == registered.id

        # Second replica using the same shared session store resolves the user
        replica_2_service = auth_mod.AuthService(user_repo, session_repo, session_ttl_seconds=3600)
        me = await replica_2_service.get_current_user(token)
        assert me.username == "anton_tutor"
        assert me.role == "tutor"

        # Logout removes token from shared store
        await replica_2_service.logout(token)

        # Subsequent /me fails with InvalidSessionError (maps to HTTP 401)
        with pytest.raises(auth_mod.InvalidSessionError):
            await replica_2_service.get_current_user(token)

    asyncio.run(scenario())
