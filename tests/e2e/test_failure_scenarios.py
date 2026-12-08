"""Failure scenarios from the task, against a temporary Compose project.

Run: python -m pytest tests/e2e -v   (needs Docker, httpx and pytest)
The project has its own volumes and random host ports, and is removed afterwards.
"""

import os
import subprocess
import time
from concurrent.futures import ThreadPoolExecutor
from functools import cached_property
from itertools import count
from pathlib import Path

import httpx
import pytest

pytestmark = pytest.mark.e2e
ROOT = Path(__file__).resolve().parents[2]
PROJECT = f"shopflow-e2e-{os.getpid()}"
ORDERS = ("orders", "orders-worker", "orders-consumer", "orders-relay")
NUMBERS = count(1)


class Stack:
    def __init__(self):
        self.env = {
            **os.environ, "COMPOSE_PROJECT_NAME": PROJECT, "GATEWAY_PORT": "0",
            "RABBITMQ_UI_PORT": "0", "JAEGER_UI_PORT": "0", "PROMETHEUS_PORT": "0",
            # Every test user registers from the same address.
            "GATEWAY_AUTH_RATE_LIMIT": "10000",
        }
        for name in [n for n in self.env if n.startswith("PAYMENTS_")]:
            del self.env[name]

    def compose(self, *args, **env):
        result = subprocess.run(
            ["docker", "compose", "--env-file", "/dev/null", "-p", PROJECT, *args], cwd=ROOT, env={**self.env, **env},
            capture_output=True, text=True, timeout=600,
        )
        assert result.returncode == 0, result.stderr[-3000:]
        return result.stdout.strip()

    def sql(self, database, query):
        return self.compose("exec", "-T", "postgres", "psql", "-X", "-U", "shopflow_admin",
                            "-d", database, "-v", "ON_ERROR_STOP=1", "-Atc", query)

    def await_value(self, database, query, expected, timeout=60):
        deadline = time.monotonic() + timeout
        while True:
            actual = self.sql(database, query)
            if actual == str(expected):
                return
            assert time.monotonic() < deadline, f"expected {expected!r}, got {actual!r}: {query}"
            time.sleep(1)

    @cached_property
    def gateway_url(self):
        # Gateway is never recreated by these tests, so its random port stays the same.
        return "http://" + self.compose("port", "gateway", "8000").replace("0.0.0.0", "127.0.0.1")

    def client(self):
        return httpx.Client(base_url=self.gateway_url, timeout=30, trust_env=False)

    def user(self):
        credentials = {"username": f"e2e-{next(NUMBERS)}", "password": "e2e-fixture-password"}
        with self.client() as client:
            assert client.post("/auth/register", json=credentials).status_code == 201
            token = client.post("/auth/login", json=credentials).json()["access_token"]
        return {"Authorization": f"Bearer {token}"}

    def product(self, on_hand):
        product_id = 1000 + next(NUMBERS)
        self.sql("catalog", f"INSERT INTO products VALUES ({product_id}, 'e2e', 100);"
                            f"INSERT INTO stock (product_id, warehouse_id, on_hand) VALUES ({product_id}, 1, {on_hand})")
        return product_id

    def order(self, product_id, headers=None):
        headers = headers or self.user()
        with self.client() as client:
            response = client.post(
                "/orders", headers={**headers, "Idempotency-Key": f"key-{next(NUMBERS)}"},
                json={"items": [{"product_id": product_id, "quantity": 1}], "latitude": 50.4, "longitude": 30.5},
            )
        assert response.status_code == 202, response.text
        return response.json()["order_id"]

    def status(self, order_id, expected, timeout=60):
        self.await_value("orders", f"SELECT status FROM orders WHERE id={order_id}", expected, timeout)

    def stock(self, product_id):
        return self.sql("catalog", f"SELECT on_hand || '/' || reserved FROM stock WHERE product_id={product_id}")

    def captures(self, order_id):
        return self.sql("payments", "SELECT count(*) FROM paymentoperation "
                        f"WHERE order_id={order_id} AND kind='CAPTURE' AND status='SUCCEEDED'")


@pytest.fixture(scope="module")
def stack():
    stack = Stack()
    try:
        stack.compose("up", "-d", "--build", "--wait", "--wait-timeout", "180")
        stack.compose("exec", "-T", "catalog", "python", "-m", "app.seed")
        yield stack
    finally:
        stack.compose("down", "--volumes", "--remove-orphans")


@pytest.fixture
def chaos(stack):
    """Recreate one Payments process with fault settings, then restore the defaults."""
    changed = []

    def apply(service, **env):
        changed.append(service)
        stack.compose("up", "-d", "--no-deps", service, **env)

    yield apply
    for service in changed:
        stack.compose("up", "-d", "--no-deps", service)


def test_happy_path(stack):
    product, headers = stack.product(3), stack.user()
    order_id = stack.order(product, headers)
    stack.status(order_id, "CONFIRMED")
    stack.await_value("notifications", f"SELECT count(*) FROM notifications WHERE order_id={order_id}", 1)
    assert stack.stock(product) == "2/0" and stack.captures(order_id) == "1"
    with stack.client() as client:
        details = client.get(f"/orders/{order_id}", headers=headers).json()
        aggregate = client.get(f"/me/orders/{order_id}", headers=headers).json()
    assert details["status"] == "CONFIRMED" and details["history"][-1]["step"] == "CONFIRMED"
    assert aggregate["partial"] is False and aggregate["products"][0]["quantity"] == 1
    # The runbook command for parked messages works inside the container.
    assert stack.compose("exec", "-T", "orders", "python", "-m", "app.dlq", "rejected") == ""
    assert "shopflow_broker_rejected 0" in stack.compose(
        "exec", "-T", "orders", "python", "-c",
        "from urllib.request import urlopen; print(urlopen('http://127.0.0.1:8000/metrics').read().decode())")


def test_authorize_500_releases_stock_and_cancels(stack, chaos):
    chaos("payments-consumer", PAYMENTS_AUTHORIZE_500_PERCENT="100")
    product = stack.product(3)
    order_id = stack.order(product)
    stack.status(order_id, "CANCELLED")
    assert stack.stock(product) == "3/0" and stack.captures(order_id) == "0"
    assert "authorization_provider_error" in stack.sql(
        "orders", f"SELECT history FROM order_sagas WHERE order_id={order_id}")
    assert stack.sql("orders", f"SELECT cancellation_reason FROM orders WHERE id={order_id}") \
        == "authorization_provider_error"
    # The customer is told about the cancellation, once.
    stack.await_value("notifications", "SELECT count(*) FROM notifications "
                      f"WHERE order_id={order_id} AND notification_type='ORDER_CANCELLED'", 1)


def test_killed_orders_service_resumes_the_saga(stack, chaos):
    chaos("payments-worker", PAYMENTS_LATENCY_P50_MS="8000", PAYMENTS_LATENCY_P99_MS="8000")
    product = stack.product(3)
    order_id = stack.order(product)
    stack.await_value("orders", f"SELECT step FROM order_sagas WHERE order_id={order_id}",
                      "AWAITING_AUTHORIZATION")
    stack.compose("kill", *ORDERS)
    time.sleep(10)  # the authorization result arrives while Orders is dead
    assert stack.sql("orders", f"SELECT status FROM orders WHERE id={order_id}") == "PENDING"
    stack.compose("start", *ORDERS)
    stack.status(order_id, "CONFIRMED")
    assert stack.captures(order_id) == "1" and stack.stock(product) == "2/0"


def test_broker_restart_loses_no_event(stack):
    product = stack.product(3)
    # One command is already queued in the broker, one is still only in Outbox.
    stack.compose("stop", "catalog-consumer")
    queued = stack.order(product)
    stack.await_value("orders", f"SELECT count(*) FROM outbox WHERE order_id={queued} AND published_at IS NOT NULL", 1)
    stack.compose("stop", "rabbitmq")
    waiting = stack.order(product)
    assert stack.sql("orders", f"SELECT count(*) FROM outbox WHERE order_id={waiting} AND published_at IS NULL") == "1"
    stack.compose("start", "rabbitmq")
    stack.compose("up", "-d", "--no-deps", "--wait", "--wait-timeout", "120", "rabbitmq")
    stack.compose("start", "catalog-consumer")
    for order_id in (queued, waiting):
        stack.status(order_id, "CONFIRMED", timeout=90)
        stack.await_value("notifications", f"SELECT count(*) FROM notifications WHERE order_id={order_id}", 1)
    assert stack.stock(product) == "1/0"


def test_duplicate_payment_callback_captures_once(stack, chaos):
    chaos("payments-relay", PAYMENTS_DUPLICATE_CALLBACK_PERCENT="100")
    product = stack.product(3)
    order_id = stack.order(product)
    stack.status(order_id, "CONFIRMED")
    stack.await_value("orders", f"SELECT count(*) FROM inbox WHERE order_id={order_id} "
                      "AND message_type='payment.authorized.v1' AND processed_at IS NOT NULL", 2)
    assert stack.captures(order_id) == "1" and stack.stock(product) == "2/0"


def test_late_authorization_success_after_timeout_is_voided(stack, chaos):
    chaos("payments-worker", PAYMENTS_AUTHORIZE_TIMEOUT_PERCENT="100")
    product = stack.product(3)
    order_id = stack.order(product)
    # The order is cancelled once the stock is back; the late authorization is voided after that.
    stack.status(order_id, "CANCELLED", timeout=120)
    assert stack.sql("orders", f"SELECT cancellation_reason FROM orders WHERE id={order_id}") \
        == "authorization_timeout"
    stack.await_value("payments", "SELECT count(*) FROM paymentoperation "
                      f"WHERE order_id={order_id} AND kind='VOID' AND status='SUCCEEDED'", 1, timeout=90)
    assert stack.stock(product) == "3/0" and stack.captures(order_id) == "0"


def test_capture_500_until_the_deadline_rolls_the_order_back(stack, chaos):
    chaos("payments-worker", PAYMENTS_OPERATION_500_PERCENT="100")
    product = stack.product(3)
    order_id = stack.order(product)
    stack.await_value("orders", f"SELECT step FROM order_sagas WHERE order_id={order_id}",
                      "AWAITING_CAPTURE_COMPENSATION", timeout=90)
    chaos("payments-worker", PAYMENTS_OPERATION_500_PERCENT="0")
    # No manual replay: a dead-lettered compensation is retried automatically (at most every 60 s).
    stack.status(order_id, "CANCELLED", timeout=120)
    assert stack.stock(product) == "3/0" and stack.captures(order_id) == "0"


def test_200_parallel_orders_for_50_units(stack):
    # A 2 GB Docker VM cannot hold the whole stack under load: drop what this test
    # does not use and restart Jaeger, which keeps earlier traces in memory.
    stack.compose("stop", "prometheus", "catalog", "payments", "notifications")
    stack.compose("restart", "jaeger")
    product = stack.product(50)
    users = [stack.user() for _ in range(20)]  # the Gateway allows 10 orders a minute per user
    stack.compose("up", "-d", "--no-deps", "--scale", "catalog-worker=2", "catalog-worker")
    with ThreadPoolExecutor(max_workers=20) as pool:
        ids = list(pool.map(lambda n: stack.order(product, users[n % 20]), range(200)))
    selected = f"SELECT count(*) FROM orders WHERE id IN ({','.join(map(str, ids))})"
    stack.await_value("orders", f"{selected} AND status IN ('CONFIRMED','CANCELLED')", 200, timeout=240)
    assert stack.sql("orders", f"{selected} AND status='CONFIRMED'") == "50"
    assert stack.stock(product) == "0/0"
