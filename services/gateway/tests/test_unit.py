import json

import httpx
import pytest

from app import upstreams
from app.main import _aggregate
from app.upstreams import FAILURE_LIMIT, CircuitBreaker, UpstreamUnavailable


def test_circuit_opens_after_repeated_failures_and_closes_after_a_probe(monkeypatch):
    clock = [100.0]
    monkeypatch.setattr(upstreams, "monotonic", lambda: clock[0])
    breaker = CircuitBreaker()
    for _ in range(FAILURE_LIMIT):
        breaker.record(breaker.admit(), failed=True)
    assert breaker.state == "open"
    with pytest.raises(UpstreamUnavailable):
        breaker.admit()

    clock[0] += upstreams.RECOVERY_SECONDS
    assert breaker.state == "half_open"
    probe = breaker.admit()
    with pytest.raises(UpstreamUnavailable):
        breaker.admit()  # one probe at a time
    breaker.record(probe, failed=False)
    assert breaker.state == "closed"


def test_aggregate_marks_the_missing_part():
    order = httpx.Response(200, json={"order_id": 1})
    body = json.loads(_aggregate(order, products=[], payments=None).body)
    assert body["partial"] is True and body["unavailable"] == ["payments"]
    assert body["order"] == {"order_id": 1} and body["payment"] is None


def test_limit_keys_keep_one_user_in_one_cluster_slot():
    from app.rate_limit import ORDER_LIMIT, REQUEST_LIMIT, client_limits, user_limits

    assert user_limits("42", create_order=True) == [
        ("shopflow:rate-limit:{42}:all", REQUEST_LIMIT), ("shopflow:rate-limit:{42}:create-order", ORDER_LIMIT),
    ]
    assert [key for key, _ in client_limits("10.0.0.1", "auth")] == ["shopflow:rate-limit:{ip:10.0.0.1}:auth"]
