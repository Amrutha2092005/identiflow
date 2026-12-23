import pandas as pd
import pytest

from src.transformation import parse_timestamps, standardize


@pytest.mark.parametrize("text", [
    "2026-12-21 10:30:00", " 2026-12-21T10:30:00 ", "21/12/2026 10:30:00",
    "2026-12-21T05:00:00Z", "2026-12-21T10:30:00+05:30", "1797829200", "1797829200000",
])
def test_every_supported_timestamp_format_gives_local_time(text):
    assert parse_timestamps(pd.Series([text]), "Asia/Kolkata")[0] == pd.Timestamp("2026-12-21 10:30:00")


@pytest.mark.parametrize("text", ["", None, "not-a-date", "2026-13-45 99:99:99", "0000-00-00 00:00:00"])
def test_bad_timestamps_become_null(text):
    assert pd.isna(parse_timestamps(pd.Series([text], dtype=object), "Asia/Kolkata")[0])


def test_messy_values_are_standardized(cfg):
    row = {"event_id": " evt7 ", "event_timestamp": "2026-12-21 10:30:00", "authentication_type": "finger",
           "service_id": "svc001", "region": "  UTTAR   PRADESH ", "status": "Failed", "response_time_ms": "250 ms",
           "failure_reason": "SERVICE_ERROR", "source_system": "service_a"}
    out = standardize(pd.DataFrame([row], dtype=object), cfg).iloc[0]
    assert (out.event_id, out.authentication_type, out.service_id) == ("EVT7", "FINGERPRINT", "SVC001")
    assert (out.region, out.status, out.response_time_ms) == ("Uttar Pradesh", "FAILURE", 250)
    assert (out.failure_reason, out.source_system) == ("Service error", "Service_A")
