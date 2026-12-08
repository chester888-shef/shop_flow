from typing import Literal

from pydantic import BaseModel, Field, SecretStr


class Credentials(BaseModel):
    username: str = Field(min_length=3, max_length=64, pattern=r"^[A-Za-z0-9_.-]+$")
    password: SecretStr = Field(min_length=8, max_length=128)


class RegisteredUser(BaseModel):
    id: int
    username: str


class RefreshRequest(BaseModel):
    refresh_token: SecretStr = Field(min_length=32, max_length=128)


class AccessToken(BaseModel):
    access_token: str
    token_type: Literal["bearer"] = "bearer"
    expires_in: int
    scope: str


class UserTokens(AccessToken):
    refresh_token: str
