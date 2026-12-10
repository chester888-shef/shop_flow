from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from os import environ
from secrets import compare_digest
from typing import Annotated

from fastapi import FastAPI, Depends, Form, HTTPException, Response
from fastapi.security import HTTPBasic, HTTPBasicCredentials
from shopflow_common.health import install_health
from shopflow_common.telemetry import instrument_http
from sqlalchemy.ext.asyncio import AsyncSession

from app.db import get_session, session_factory
from app.schemas import AccessToken, Credentials, RefreshRequest, RegisteredUser, UserTokens
from app.services import login, refresh, register
from app.tokens import SERVICE_ACCESS_SECONDS, issue_access_token, provision_signing_key, public_keys

CLIENT_SCOPES = {
    "orders": ("IDENTITY_ORDERS_CLIENT_SECRET", frozenset({"payments:write", "payments:read"})),
    "gateway": ("IDENTITY_GATEWAY_CLIENT_SECRET", frozenset({"orders:read", "catalog:read", "payments:read"})),
    "notifications": ("IDENTITY_NOTIFICATIONS_CLIENT_SECRET", frozenset({"notifications:read"})),
}
Session = Annotated[AsyncSession, Depends(get_session)]
basic = HTTPBasic(auto_error=False)


@asynccontextmanager
async def lifespan(_app: FastAPI) -> AsyncIterator[None]:
    await provision_signing_key()
    yield


app = FastAPI(title="ShopFlow Identity", lifespan=lifespan)
instrument_http(app)
install_health(app, session_factory)


@app.post("/auth/register", status_code=201)
async def register_user(credentials: Credentials, session: Session) -> RegisteredUser:
    user = await register(session, credentials)
    if user is None:
        raise HTTPException(409, "Username is already registered")
    return user


@app.post("/auth/login")
async def login_user(credentials: Credentials, session: Session, response: Response) -> UserTokens:
    tokens = await login(session, credentials)
    if tokens is None:
        raise HTTPException(401, "Invalid credentials")
    response.headers["Cache-Control"] = "no-store"
    return tokens


@app.post("/auth/refresh")
async def refresh_user(body: RefreshRequest, session: Session, response: Response) -> UserTokens:
    tokens = await refresh(session, body.refresh_token.get_secret_value())
    if tokens is None:
        raise HTTPException(401, "Invalid refresh token")
    response.headers["Cache-Control"] = "no-store"
    return tokens


@app.get("/.well-known/jwks.json")
async def jwks(session: Session) -> dict[str, list[dict]]:
    return {"keys": await public_keys(session)}


@app.post("/auth/token")
async def client_token(
    session: Session,
    response: Response,
    grant_type: Annotated[str, Form()],
    credentials: Annotated[HTTPBasicCredentials | None, Depends(basic)],
    scope: Annotated[str, Form(max_length=256)] = "",
    client_id: Annotated[str | None, Form(max_length=64)] = None,
    client_secret: Annotated[str | None, Form(max_length=512)] = None,
) -> AccessToken:
    if grant_type != "client_credentials":
        raise HTTPException(400, "unsupported_grant_type")
    if credentials is not None:
        if client_id is not None or client_secret is not None:
            raise HTTPException(400, "invalid_request")
        client_id, client_secret = credentials.username, credentials.password

    client = CLIENT_SCOPES.get(client_id or "")
    if client is None or client_id is None or client_secret is None:
        raise HTTPException(401, "invalid_client", headers={"WWW-Authenticate": "Basic"})
    secret_name, allowed_scopes = client
    secret = environ.get(secret_name)
    if not secret or not compare_digest(secret.encode(), client_secret.encode()):
        raise HTTPException(401, "invalid_client", headers={"WWW-Authenticate": "Basic"})
    requested = frozenset(scope.split()) or allowed_scopes
    if not requested <= allowed_scopes:
        raise HTTPException(400, "invalid_scope")

    granted = " ".join(sorted(requested))
    token = await issue_access_token(
        session, subject=client_id, token_use="service", scopes=granted,
        expires_in=SERVICE_ACCESS_SECONDS,
    )
    response.headers["Cache-Control"] = "no-store"
    return AccessToken(access_token=token, expires_in=SERVICE_ACCESS_SECONDS, scope=granted)
