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
    """Verify access tokens against a cached JWKS.

    A cached key stays usable while Identity is unreachable: the token's own `exp`
    still bounds its lifetime, so an Identity outage does not reject valid tokens.
    """

    def __init__(
        self, jwks_url: str, *, cache_seconds: float = 60, retry_seconds: float = 5,
        unknown_kid_seconds: float = 1,
    ) -> None:
        self.jwks_url = jwks_url
        self.cache_seconds = cache_seconds
        self.retry_seconds = retry_seconds
        self.unknown_kid_seconds = unknown_kid_seconds
        self.keys: dict[str, jwt.PyJWK] = {}
        self.expires_at = 0.0
        self.next_refresh_at = 0.0
        self.last_refresh_failed = False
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
        key = self.keys.get(kid)
        if key is not None and monotonic() < self.expires_at:
            return key  # Fast path: no lock, no network.

        async with self.lock:
            now = monotonic()
            stale = now >= self.expires_at
            if (stale or kid not in self.keys) and now >= self.next_refresh_at:
                try:
                    await self._refresh()
                except JWKSUnavailable:
                    # Back off instead of making every request wait for a dead Identity.
                    self.last_refresh_failed = True
                    self.next_refresh_at = monotonic() + self.retry_seconds
                else:
                    self.last_refresh_failed = False
                    # An unknown kid may be forged: do not refetch JWKS for each such token.
                    self.next_refresh_at = monotonic() + (0 if kid in self.keys else self.unknown_kid_seconds)
            key = self.keys.get(kid)
            if key is not None:
                return key
            if self.last_refresh_failed:
                raise JWKSUnavailable
            raise jwt.InvalidTokenError("Unknown signing key")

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
