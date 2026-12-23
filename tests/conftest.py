import json

import duckdb
import pytest

from src.config import COLUMNS, load_config

GOOD = {
    "event_id": "EVT1", "event_timestamp": "2026-12-21 10:30:00", "authentication_type": "OTP", "service_id": "SVC001",
    "region": "Bihar", "status": "SUCCESS", "response_time_ms": "250", "failure_reason": None, "source_system": "Service_B",
}


@pytest.fixture
def cfg(tmp_path):
    return load_config(tmp_path / "data")


@pytest.fixture
def land(cfg):
    """Write records (dicts overriding a valid event, or raw text lines) as a JSON lines file."""
    def _land(*records, name="events_20261221T1200_Service_B.json"):
        lines = [r if isinstance(r, str) else json.dumps({**GOOD, **r}) for r in records]
        (cfg.landing / name).write_text("\n".join(lines) + "\n", encoding="utf-8")
    return _land


@pytest.fixture
def sql(cfg):
    def _sql(q):
        con = duckdb.connect(str(cfg.warehouse))
        try:
            return con.execute(q).fetchall()
        finally:
            con.close()
    return _sql


assert set(GOOD) == set(COLUMNS)
