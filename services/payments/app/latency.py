from dataclasses import dataclass
from datetime import timedelta
from functools import lru_cache
from os import environ
from random import random


@dataclass(frozen=True)
class CallbackLatency:
    p50_ms: int
    p99_ms: int

    def __post_init__(self) -> None:
        if not 0 <= self.p50_ms <= self.p99_ms <= 2**31 - 1:
            raise ValueError("Expected 0 <= PAYMENTS_LATENCY_P50_MS <= PAYMENTS_LATENCY_P99_MS <= 2147483647")

    def quantile_ms(self, percentile: float) -> float:
        if percentile <= 0.5:
            return self.p50_ms
        fraction = min(1.0, (percentile - 0.5) / 0.49)
        return self.p50_ms + fraction * (self.p99_ms - self.p50_ms)

    def sample(self) -> timedelta:
        return timedelta(milliseconds=self.quantile_ms(random()))


@lru_cache
def callback_latency() -> CallbackLatency:
    return CallbackLatency(int(environ.get("PAYMENTS_LATENCY_P50_MS", "0")),
                           int(environ.get("PAYMENTS_LATENCY_P99_MS", "0")))
