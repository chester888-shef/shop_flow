import pytest

from app import tokens
from app.schemas import Credentials
from app.services import login, refresh, register

pytestmark = pytest.mark.integration


@pytest.fixture(autouse=True)
def signing(monkeypatch, sessions):
    monkeypatch.setenv("IDENTITY_SIGNING_SECRET", "integration-signing-secret-0123456789")
    monkeypatch.setattr(tokens, "session_factory", lambda: sessions)


async def test_refresh_reuse_revokes_the_whole_family(sessions):
    await tokens.provision_signing_key()
    credentials = Credentials(username="reuse-user", password="long-enough-password")
    async with sessions() as session:
        assert await register(session, credentials)
    async with sessions() as session:
        first = await login(session, credentials)
    async with sessions() as session:
        second = await refresh(session, first.refresh_token)
    assert second and second.refresh_token != first.refresh_token
    async with sessions() as session:
        assert await refresh(session, first.refresh_token) is None
    async with sessions() as session:
        assert await refresh(session, second.refresh_token) is None


async def test_rotation_publishes_two_keys(sessions):
    first = await tokens.provision_signing_key()
    second = await tokens.provision_signing_key(rotate=True)
    async with sessions() as session:
        kids = {key["kid"] for key in await tokens.public_keys(session)}
    assert {first, second} <= kids and first != second
