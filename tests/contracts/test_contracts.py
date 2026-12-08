import json
import re
from pathlib import Path
from uuid import uuid4

import pytest
from compat import breaking_changes
from shopflow_common.contracts import CONTRACTS

SCHEMAS = Path(__file__).parent / "schemas"


def test_every_type_is_versioned_and_has_a_saved_schema():
    assert all(re.search(r"\.v\d+$", name) for name in CONTRACTS)
    assert {path.stem for path in SCHEMAS.glob("*.json")} == set(CONTRACTS)


@pytest.mark.parametrize("message_type", sorted(CONTRACTS))
def test_schema_stays_compatible(message_type):
    saved = json.loads((SCHEMAS / f"{message_type}.json").read_text())
    current = CONTRACTS[message_type].model_json_schema()
    assert breaking_changes(saved, current) == [], "publish a new .vN type instead"


def test_a_message_written_by_the_v1_producer_is_still_readable():
    queued = {"order_id": 7, "user_id": 3, "total_minor": 1250}
    assert CONTRACTS["order.confirmed.v1"].model_validate(queued).total_minor == 1250
    capture = {"order_id": 7, "operation_id": str(uuid4()), "amount_minor": 1250}
    assert CONTRACTS["payments.capture.v1"].model_validate(capture).order_id == 7


@pytest.mark.parametrize("change", [
    lambda s: s["properties"].pop("user_id"),
    lambda s: s["required"].remove("user_id"),
    lambda s: s["required"].append("currency") or s["properties"].update(currency={"type": "string"}),
    lambda s: s["properties"]["total_minor"].update(type="string"),
])
def test_the_checker_rejects_incompatible_changes(change):
    saved = json.loads((SCHEMAS / "order.confirmed.v1.json").read_text())
    changed = json.loads(json.dumps(saved))
    change(changed)
    assert breaking_changes(saved, changed)
