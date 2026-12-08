"""The broker itself enforces who may send messages to whom (infra/rabbitmq/definitions.json)."""

from pathlib import Path

import pytest
from aio_pika import Message, connect
from aio_pika.exceptions import AMQPException
from shopflow_common.messaging import declare_topology, inbox_exchange
from testcontainers.community.rabbitmq import RabbitMqContainer

pytestmark = pytest.mark.integration
DEFINITIONS = Path(__file__).resolve().parents[2] / "infra" / "rabbitmq"
SERVICES = ("orders", "catalog", "payments", "notifications")
ALLOWED = {
    "orders": {"orders", "catalog", "payments", "notifications"},
    "catalog": {"catalog", "orders"},
    "payments": {"payments", "orders"},
    "notifications": {"notifications"},
}


@pytest.fixture(scope="module")
def broker_port():
    # The admin user from the definitions replaces the image's default user.
    container = (
        RabbitMqContainer("rabbitmq:4", username="shopflow", password="shopflow_local")
        .with_volume_mapping(str(DEFINITIONS / "definitions.conf"), "/etc/rabbitmq/conf.d/20-definitions.conf")
        .with_volume_mapping(str(DEFINITIONS / "definitions.json"), "/etc/rabbitmq/definitions.json")
    )
    with container as rabbit:
        yield rabbit.get_exposed_port(5672), rabbit.get_container_host_ip()


def service_url(broker_port, service: str) -> str:
    port, host = broker_port
    return f"amqp://shopflow_{service}:{service}_broker_local@{host}:{port}/"


async def can_publish(url: str, exchange_name: str | None, routing_key: str = "commands") -> bool:
    connection = await connect(url)
    async with connection:
        channel = await connection.channel(on_return_raises=True)
        exchange = (
            channel.default_exchange if exchange_name is None
            else await channel.get_exchange(exchange_name, ensure=False)
        )
        try:
            await exchange.publish(Message(b"{}"), routing_key=routing_key, mandatory=True, timeout=5)
        except AMQPException:
            return False
        return True


@pytest.mark.parametrize("service", SERVICES)
async def test_each_service_publishes_only_where_the_saga_needs(broker_port, service):
    url = service_url(broker_port, service)
    connection = await connect(url)
    async with connection:
        await declare_topology(await connection.channel(), service)  # its own topology only
    for target in SERVICES:
        assert await can_publish(url, inbox_exchange(target)) is (target in ALLOWED[service]), target
    # The default exchange would bypass the rules, so nobody may use it.
    assert await can_publish(url, None, f"{service}.commands") is False


async def test_notifications_cannot_reach_payments(broker_port):
    url = service_url(broker_port, "notifications")
    assert await can_publish(url, "payments.in") is False
    assert await can_publish(url, None, "payments.commands") is False
