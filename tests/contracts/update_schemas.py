"""Save schemas for NEW message types only. A saved version is never overwritten."""

import json
from pathlib import Path

from shopflow_common.contracts import CONTRACTS

SCHEMAS = Path(__file__).parent / "schemas"

if __name__ == "__main__":
    for message_type, model in CONTRACTS.items():
        path = SCHEMAS / f"{message_type}.json"
        if not path.exists():
            path.write_text(json.dumps(model.model_json_schema(), indent=2, sort_keys=True) + "\n")
            print(f"saved {path.name}")
