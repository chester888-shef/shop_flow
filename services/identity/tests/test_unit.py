import pytest
from shopflow_common.auth import JWTVerifier

from app import tokens
from app.main import CLIENT_SCOPES


def test_notifications_client_cannot_ask_for_payments():
    _secret, scopes = CLIENT_SCOPES["notifications"]
    assert not any(scope.startswith("payments:") for scope in scopes)


async def test_verifier_accepts_both_keys_during_rotation(monkeypatch):
    import jwt

    monkeypatch.setenv("IDENTITY_SIGNING_SECRET", "unit-test-signing-secret-0123456789")
    old, new = tokens._generate_key(), tokens._generate_key()
    verifier = JWTVerifier("http://unused")
    verifier.keys = {key.kid: jwt.PyJWK.from_dict(key.public_jwk) for key in (old, new)}
    verifier.expires_at = float("inf")
    for key in (old, new):
        private = tokens._cipher().decrypt(key.encrypted_private_key.encode())
        token = jwt.encode(
            {"sub": "1", "iss": "shopflow-identity", "aud": "shopflow-api", "iat": 1, "exp": 2**31,
             "token_use": "user", "scope": "orders:read"},
            private, algorithm="RS256", headers={"kid": key.kid},
        )
        assert (await verifier.verify(token)).subject == "1"

    with pytest.raises(jwt.InvalidTokenError):
        await verifier.verify(jwt.encode({"sub": "1"}, "x" * 32, algorithm="HS256", headers={"kid": old.kid}))
