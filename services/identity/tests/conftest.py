import sys
from pathlib import Path

SERVICE_DIR = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(SERVICE_DIR))

import pytest

from service_db import postgres_sessions


@pytest.fixture(scope="session")
def sessions():
    yield from postgres_sessions(SERVICE_DIR)
