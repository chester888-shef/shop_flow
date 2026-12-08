"""Unit tests for the shared package: retries, the worker loop and token verification."""

import asyncio
import logging
from contextlib import asynccontextmanager
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from uuid import uuid4

import httpx
import jwt
import pytest
from cryptography.hazmat.primitives.asymmetric import rsa
from shopflow_common import auth
from shopflow_common.inbox import MAX_ATTEMPTS, MAX_REDRIVE_DELAY, InboxPolicy
from shopflow_common.messaging import route
from shopflow_common.worker import run_processors

NOW = datetime(2026, 1, 1, tzinfo=UTC)


class FailureSession:
    def __init__(self):
        self.added = []

    async def execute(self, _statement):
        return SimpleNamespace(scalar_one=lambda: NOW)

    def add(self, item):
        self.added.append(item)


def inbox_message(message_type):
    return SimpleNamespace(
        message_id=uuid4(), order_id=1, message_type=message_type, sequence=3, payload={},
        failed_attempts=0, last_error=None, next_attempt_at=None, dead_lettered_at=None,
    )


async def fail(policy, message, session, times):
    for _ in range(times):
        await policy._record_failure(session, message, ValueError("provider down"))


@pytest.mark.parametrize("redrive", [False, True])
async def test_fifth_failure_dead_letters_and_compensations_keep_retrying(redrive):
    policy = InboxPolicy("payments", None, lambda **fields: SimpleNamespace(**fields),
                         redrive_types=("payments.void.v1",) if redrive else ())
    message, session = inbox_message("payments.void.v1"), FailureSession()

    await fail(policy, message, session, MAX_ATTEMPTS - 1)
    assert message.dead_lettered_at is None and message.next_attempt_at == NOW + timedelta(seconds=8)

    await fail(policy, message, session, 1)
    assert message.dead_lettered_at == NOW
    assert [item.destination for item in session.added] == ["payments.dlq"]
    if not redrive:
        assert message.next_attempt_at is None  # waits for a manual replay
        return

    # Retried on its own, at most every MAX_REDRIVE_DELAY; announced in the DLQ only once.
    await fail(policy, message, session, 3)
    assert message.next_attempt_at == NOW + MAX_REDRIVE_DELAY
    assert len(session.added) == 1 and message.failed_attempts == MAX_ATTEMPTS + 3


def test_outbox_destinations_map_to_service_exchanges():
    assert route("payments") == ("payments.in", "commands")
    assert route("orders.dlq") == ("orders.in", "dlq")


async def test_a_failing_processor_does_not_stop_the_others():
    calls = {"broken": 0, "healthy": 0}

    async def broken(_session):
        calls["broken"] += 1
        raise ValueError("poison")

    async def healthy(_session):
        calls["healthy"] += 1
        return False

    @asynccontextmanager
    async def sessions():
        yield None

    with pytest.raises(TimeoutError):
        await asyncio.wait_for(run_processors(sessions, [broken, healthy], logging.getLogger("test")), 0.8)
    assert calls["healthy"] >= 3
    assert calls["broken"] == 1  # paused for a second after the failure


@pytest.fixture
def signed_token():
    key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
    jwk = jwt.algorithms.RSAAlgorithm.to_jwk(key.public_key(), as_dict=True) | {"kid": "k1", "use": "sig", "alg": "RS256"}
    now = datetime.now(UTC)
    claims = {"sub": "7", "iss": auth.ISSUER, "aud": auth.AUDIENCE, "iat": now, "exp": now + timedelta(minutes=5),
              "token_use": "user", "scope": "orders:read"}

    def token(kid="k1"):
        return jwt.encode(claims, key, algorithm="RS256", headers={"kid": kid})

    return jwk, token


@pytest.fixture
def identity(monkeypatch):
    state = {"up": True, "calls": 0, "keys": []}

    def handler(_request):
        state["calls"] += 1
        return httpx.Response(200, json={"keys": state["keys"]}) if state["up"] else httpx.Response(503)

    client = httpx.AsyncClient
    monkeypatch.setattr(auth.httpx, "AsyncClient", lambda **_: client(transport=httpx.MockTransport(handler)))
    return state


async def test_cached_keys_keep_working_while_identity_is_down(identity, signed_token):
    jwk, token = signed_token
    identity["keys"] = [jwk]
    verifier = auth.JWTVerifier("http://identity/jwks", cache_seconds=0, retry_seconds=60)
    assert (await verifier.verify(token())).subject == "7"

    identity["up"] = False
    for _ in range(5):
        assert (await verifier.verify(token())).subject == "7"
    # One failed refresh, then a pause: requests do not each wait for a dead Identity.
    assert identity["calls"] == 2
    # A key we never saw cannot be checked while Identity is down: 503, not 401.
    with pytest.raises(auth.JWKSUnavailable):
        await verifier.verify(token("rotated"))


async def test_unknown_key_does_not_refetch_jwks_for_every_token(identity, signed_token):
    jwk, token = signed_token
    identity["keys"] = [jwk]
    verifier = auth.JWTVerifier("http://identity/jwks", unknown_kid_seconds=60)
    for _ in range(3):
        with pytest.raises(jwt.InvalidTokenError):
            await verifier.verify(token("forged"))
    assert identity["calls"] == 1


def test_sigterm_becomes_a_normal_exit_so_buffered_spans_are_flushed():
    import signal

    from shopflow_common import telemetry

    previous = signal.getsignal(signal.SIGTERM)
    signal.signal(signal.SIGTERM, signal.SIG_DFL)
    try:
        telemetry._exit_cleanly_on_sigterm()
        with pytest.raises(SystemExit):
            signal.getsignal(signal.SIGTERM)(signal.SIGTERM, None)
    finally:
        signal.signal(signal.SIGTERM, previous)
