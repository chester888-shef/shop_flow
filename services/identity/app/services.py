import hashlib
from datetime import UTC, datetime, timedelta
from secrets import token_urlsafe
from uuid import uuid4

from pwdlib import PasswordHash
from sqlalchemy import select
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.ext.asyncio import AsyncSession
from starlette.concurrency import run_in_threadpool

from app.models import RefreshFamily, RefreshToken, User
from app.schemas import Credentials, RegisteredUser, UserTokens
from app.tokens import USER_ACCESS_SECONDS, issue_access_token

REFRESH_LIFETIME = timedelta(days=7)
USER_SCOPES = "orders:read orders:write"
password_hash = PasswordHash.recommended()
DUMMY_HASH = password_hash.hash(token_urlsafe(32))


async def register(session: AsyncSession, credentials: Credentials) -> RegisteredUser | None:
    username = credentials.username.lower()
    hashed_password = await run_in_threadpool(password_hash.hash, credentials.password.get_secret_value())
    async with session.begin():
        statement = (
            insert(User)
            .values(username=username, password_hash=hashed_password)
            .on_conflict_do_nothing(index_elements=["username"])
            .returning(User.id)
        )
        user_id = (await session.scalars(statement)).one_or_none()
    if user_id is None:
        return None
    return RegisteredUser(id=user_id, username=username)


async def login(session: AsyncSession, credentials: Credentials) -> UserTokens | None:
    async with session.begin():
        user = await session.scalar(select(User).where(User.username == credentials.username.lower()))
        valid = await run_in_threadpool(
            password_hash.verify,
            credentials.password.get_secret_value(),
            user.password_hash if user is not None else DUMMY_HASH,
        )
        if user is None or not valid:
            return None
        family = RefreshFamily(id=uuid4(), user_id=user.id, expires_at=datetime.now(UTC) + REFRESH_LIFETIME)
        session.add(family)
        await session.flush()
        return await _issue_user_tokens(session, family)


async def refresh(session: AsyncSession, token: str) -> UserTokens | None:
    digest = _digest(token)
    async with session.begin():
        family_id = await session.scalar(select(RefreshToken.family_id).where(RefreshToken.digest == digest))
        if family_id is None:
            return None

        family = await session.get_one(RefreshFamily, family_id, with_for_update=True)
        previous = await session.get_one(RefreshToken, digest)
        now = datetime.now(UTC)
        if family.revoked_at is not None or family.expires_at <= now:
            return None
        if previous.used_at is not None:
            family.revoked_at = now
            return None

        previous.used_at = now
        return await _issue_user_tokens(session, family)


async def _issue_user_tokens(session: AsyncSession, family: RefreshFamily) -> UserTokens:
    refresh_token = token_urlsafe(32)
    session.add(RefreshToken(digest=_digest(refresh_token), family_id=family.id))
    access = await issue_access_token(
        session, subject=str(family.user_id), token_use="user", scopes=USER_SCOPES,
        expires_in=USER_ACCESS_SECONDS,
    )
    return UserTokens(
        access_token=access, refresh_token=refresh_token, expires_in=USER_ACCESS_SECONDS,
        scope=USER_SCOPES,
    )


def _digest(token: str) -> str:
    return hashlib.sha256(token.encode()).hexdigest()
