import asyncio
from argparse import ArgumentParser
from base64 import urlsafe_b64encode
from datetime import UTC, datetime, timedelta
from hashlib import sha256
from os import environ
from typing import Literal
from uuid import uuid4

import jwt
from cryptography.fernet import Fernet
from cryptography.hazmat.primitives import serialization
from cryptography.hazmat.primitives.asymmetric import rsa
from shopflow_common.auth import AUDIENCE, ISSUER
from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncSession
from starlette.concurrency import run_in_threadpool

from app.db import session_factory
from app.models import SigningKey

USER_ACCESS_SECONDS = 900
SERVICE_ACCESS_SECONDS = 300
KEY_OVERLAP = timedelta(seconds=USER_ACCESS_SECONDS + 30)
SIGNING_KEY_LOCK = 481613


def _cipher() -> Fernet:
    secret = environ["IDENTITY_SIGNING_SECRET"].encode()
    if len(secret) < 32:
        raise ValueError("IDENTITY_SIGNING_SECRET must contain at least 32 bytes")
    return Fernet(urlsafe_b64encode(sha256(secret).digest()))


def _generate_key() -> SigningKey:
    private_key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
    kid = uuid4().hex
    pem = private_key.private_bytes(
        serialization.Encoding.PEM,
        serialization.PrivateFormat.PKCS8,
        serialization.NoEncryption(),
    )
    jwk = jwt.algorithms.RSAAlgorithm.to_jwk(private_key.public_key(), as_dict=True)
    jwk.update(kid=kid, use="sig", alg="RS256")
    return SigningKey(
        kid=kid, encrypted_private_key=_cipher().encrypt(pem).decode(), public_jwk=jwk, active=True,
    )


async def provision_signing_key(*, rotate: bool = False) -> str:
    _cipher()
    async with session_factory().begin() as session:
        await session.execute(select(func.pg_advisory_xact_lock(SIGNING_KEY_LOCK)))
        active = await session.scalar(select(SigningKey).where(SigningKey.active.is_(True)))
        if active is not None:
            if not rotate:
                return active.kid
            active.active = False
            active.retire_at = datetime.now(UTC) + KEY_OVERLAP
            active.encrypted_private_key = None
            await session.flush()

        key = await run_in_threadpool(_generate_key)
        session.add(key)
        return key.kid


async def public_keys(session: AsyncSession) -> list[dict]:
    statement = select(SigningKey.public_jwk).where(
        SigningKey.active.is_(True) | (SigningKey.retire_at > func.now())
    )
    return list((await session.scalars(statement)).all())


async def issue_access_token(
    session: AsyncSession,
    *,
    subject: str,
    token_use: Literal["user", "service"],
    scopes: str,
    expires_in: int,
) -> str:
    key = (await session.scalars(select(SigningKey).where(SigningKey.active.is_(True)))).one()
    if key.encrypted_private_key is None:
        raise ValueError("Active signing key is missing its private key")
    now = datetime.now(UTC)
    claims = {
        "sub": subject, "iss": ISSUER, "aud": AUDIENCE, "iat": now,
        "exp": now + timedelta(seconds=expires_in), "token_use": token_use, "scope": scopes,
    }
    private_key = _cipher().decrypt(key.encrypted_private_key.encode())
    return await run_in_threadpool(jwt.encode, claims, private_key, algorithm="RS256", headers={"kid": key.kid})


if __name__ == "__main__":
    parser = ArgumentParser()
    parser.add_argument("action", choices=["rotate"])
    parser.parse_args()
    print(asyncio.run(provision_signing_key(rotate=True)))
