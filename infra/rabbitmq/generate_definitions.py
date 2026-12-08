"""Write definitions.json: broker users, their permissions and the whole topology.

Run after changing a password or a permission: python infra/rabbitmq/generate_definitions.py
The passwords are for local runs only and match the AMQP URLs in compose.yaml.
"""

import base64
import hashlib
import json
import os
from pathlib import Path

SERVICES = ("orders", "catalog", "payments", "notifications")
# Exchanges each service may publish to, besides its own `<service>.in`.
PUBLISHES_TO = {
    "orders": ("catalog", "payments", "notifications"),
    "catalog": ("orders",),
    "payments": ("orders",),
    "notifications": (),
}
ADMIN = ("shopflow", "shopflow_local")  # management UI and runbook commands only


def password_hash(password: str) -> str:
    """RabbitMQ rabbit_password_hashing_sha256: base64(salt + sha256(salt + password))."""
    salt = os.urandom(4)
    return base64.b64encode(salt + hashlib.sha256(salt + password.encode()).digest()).decode()


def user(name: str, password: str, tags: list[str]) -> dict:
    return {
        "name": name, "password_hash": password_hash(password),
        "hashing_algorithm": "rabbit_password_hashing_sha256", "tags": tags,
    }


def main() -> None:
    users = [user(*ADMIN, ["administrator"])]
    permissions = [{"user": ADMIN[0], "vhost": "/", "configure": ".*", "write": ".*", "read": ".*"}]
    exchanges, queues, bindings = [], [], []
    for service in SERVICES:
        users.append(user(f"shopflow_{service}", f"{service}_broker_local", []))
        targets = "|".join(f"{other}\\.in" for other in PUBLISHES_TO[service])
        permissions.append({
            "user": f"shopflow_{service}", "vhost": "/",
            # Own exchange and queues only: declare, bind, consume, publish.
            "configure": f"^{service}\\.", "read": f"^{service}\\.",
            "write": f"^({service}\\..*{'|' + targets if targets else ''})$",
        })
        exchanges.append({
            "name": f"{service}.in", "vhost": "/", "type": "direct", "durable": True,
            "auto_delete": False, "internal": False, "arguments": {},
        })
        for kind in ("commands", "dlq", "rejected"):
            queues.append({
                "name": f"{service}.{kind}", "vhost": "/", "durable": True,
                "auto_delete": False, "arguments": {},
            })
            bindings.append({
                "source": f"{service}.in", "vhost": "/", "destination": f"{service}.{kind}",
                "destination_type": "queue", "routing_key": kind, "arguments": {},
            })
    definitions = {
        "users": users, "vhosts": [{"name": "/"}], "permissions": permissions,
        "exchanges": exchanges, "queues": queues, "bindings": bindings,
    }
    path = Path(__file__).with_name("definitions.json")
    path.write_text(json.dumps(definitions, indent=2) + "\n")
    print(f"saved {path}")


if __name__ == "__main__":
    main()
