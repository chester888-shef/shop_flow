import asyncio
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from functools import lru_cache
from os import environ
from time import monotonic
from typing import Annotated, Literal

import httpx
import jwt
from fastapi import Depends, HTTPException
from fastapi.security import HTTPAuthorizationCredentials, HTTPBearer

ISSUER = "shopflow-identity"
AUDIENCE = "shopflow-api"
bearer = HTTPBearer(auto_error=False)


@dataclass(frozen=True)
class Principal:
    subject: str
    token_use: Literal["user", "service"]
    scopes: frozenset[str]


class JWKSUnavailable(Exception):
    pass


class JWTVerifier:
    def __init__(self, jwks_url: str, *, cache_seconds: int = 60) -> None:
        self.jwks_url = jwks_url
        self.cache_seconds = cache_seconds
        self.keys: dict[str, jwt.PyJWK] = {}
        self.expires_at = 0.0
        self.retry_unknown_after = 0.0
        self.lock = asyncio.Lock()

    async def verify(self, token: str) -> Principal:
        header = jwt.get_unverified_header(token)
        kid = header.get("kid")
        if header.get("alg") != "RS256" or not isinstance(kid, str) or not 1 <= len(kid) <= 128:
            raise jwt.InvalidTokenError("Invalid signing key header")

        key = await self._find_key(kid)
        claims = jwt.decode(
            token, key=key.key, algorithms=["RS256"], issuer=ISSUER, audience=AUDIENCE,
            options={"require": ["exp", "iat", "sub", "iss", "aud", "token_use", "scope"]},
        )
        token_use = claims["token_use"]
        scope = claims["scope"]
        if token_use not in ("user", "service") or not isinstance(scope, str):
            raise jwt.InvalidTokenError("Invalid access claims")
        return Principal(claims["sub"], token_use, frozenset(scope.split()))

    async def _find_key(self, kid: str) -> jwt.PyJWK:
        async with self.lock:
            now = monotonic()
            if now >= self.expires_at or (kid not in self.keys and now >= self.retry_unknown_after):
                await self._refresh()
                if kid not in self.keys:
                    self.retry_unknown_after = monotonic() + 1
            key = self.keys.get(kid)
            if key is None:
                raise jwt.InvalidTokenError("Unknown signing key")
            return key

    async def _refresh(self) -> None:
        try:
            async with httpx.AsyncClient(timeout=3, trust_env=False) as client:
                response = await client.get(self.jwks_url)
                response.raise_for_status()
            keys = {
                item["kid"]: jwt.PyJWK.from_dict(item, algorithm="RS256")
                for item in response.json()["keys"]
                if item.get("kty") == "RSA" and item.get("alg") == "RS256"
                and item.get("use") == "sig"
            }
            if not keys:
                raise ValueError("JWKS returned no RSA signing keys")
        except (httpx.HTTPError, jwt.PyJWTError, AttributeError, KeyError, TypeError, ValueError) as exc:
            raise JWKSUnavailable from exc
        self.keys = keys
        self.expires_at = monotonic() + self.cache_seconds


@lru_cache
def _get_verifier() -> JWTVerifier:
    url = environ.get("AUTH_JWKS_URL")
    if not url:
        raise JWKSUnavailable
    return JWTVerifier(url)


def require_scope(scope: str, *, token_use: Literal["user", "service"]) -> Callable[..., Awaitable[Principal]]:
    async def authenticate(
        credentials: Annotated[HTTPAuthorizationCredentials | None, Depends(bearer)],
    ) -> Principal:
        if credentials is None:
            raise HTTPException(401, "Bearer token required", headers={"WWW-Authenticate": "Bearer"})
        try:
            principal = await _get_verifier().verify(credentials.credentials)
        except jwt.InvalidTokenError as exc:
            raise HTTPException(401, "Invalid access token", headers={"WWW-Authenticate": "Bearer"}) from exc
        except JWKSUnavailable as exc:
            raise HTTPException(503, "Signing keys are unavailable") from exc
        if principal.token_use != token_use or scope not in principal.scopes:
            raise HTTPException(403, "Insufficient scope")
        return principal

    return authenticate
