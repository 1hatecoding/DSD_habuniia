from typing import Literal

from pydantic import BaseModel, Field


class RegisterRequest(BaseModel):
    username: str = Field(..., min_length=3, max_length=64)
    password: str = Field(..., min_length=6, max_length=128)
    role: Literal["tutor", "student"] = "student"


class LoginRequest(BaseModel):
    username: str = Field(..., min_length=3, max_length=64)
    password: str = Field(..., min_length=1, max_length=128)


class UserResponse(BaseModel):
    id: int
    username: str
    role: Literal["tutor", "student"]


class LoginResponse(BaseModel):
    access_token: str
    token_type: str = "bearer"
    user: UserResponse
    handled_by: str


class MeResponse(BaseModel):
    id: int
    username: str
    role: Literal["tutor", "student"]
    handled_by: str


class LogoutResponse(BaseModel):
    message: str
    handled_by: str
