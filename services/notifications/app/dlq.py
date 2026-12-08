from shopflow_common.inbox import run_dlq_cli

from app.db import session_factory
from app.inbox_retry import policy


if __name__ == "__main__":
    raise SystemExit(run_dlq_cli(session_factory(), policy))
