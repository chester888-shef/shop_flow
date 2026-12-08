from datetime import timedelta
from uuid import uuid4

import pytest

from app.latency import CallbackLatency
from app.relay import duplicate_callback_id


def test_latency_follows_the_configured_percentiles():
    profile = CallbackLatency(250, 800)
    assert profile.quantile_ms(0.5) == 250
    assert profile.quantile_ms(0.99) == 800
    assert 250 < profile.quantile_ms(0.75) < 800
    assert CallbackLatency(0, 0).sample() == timedelta()


@pytest.mark.parametrize("profile", [(-1, 10), (20, 10)])
def test_invalid_latency_profile_is_rejected(profile):
    with pytest.raises(ValueError):
        CallbackLatency(*profile)


def test_duplicate_callback_id_is_stable_and_only_for_orders():
    message_id = uuid4()
    first = duplicate_callback_id(message_id, "orders", percent=100)
    assert first == duplicate_callback_id(message_id, "orders", percent=100) != message_id
    assert duplicate_callback_id(message_id, "payments.dlq", percent=100) is None
    assert duplicate_callback_id(message_id, "orders", percent=0) is None
