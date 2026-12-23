import json

import pandas as pd
import pytest

from src import pipeline, warehouse
from src.generate_events import generate
from tests.conftest import GOOD

SILVER = "SELECT * EXCLUDE (run_id) FROM silver.events ORDER BY event_id"


@pytest.mark.parametrize("change, reason", [
    ({"event_id": ""}, "MISSING_EVENT_ID"),
    ({"event_id": "X-1"}, "INVALID_EVENT_ID"),
    ({"event_timestamp": "nope"}, "INVALID_EVENT_TIMESTAMP"),
    ({"event_timestamp": "2099-01-01 00:00:00"}, "FUTURE_EVENT_TIMESTAMP"),
    ({"event_timestamp": "1999-01-01 00:00:00"}, "STALE_EVENT_TIMESTAMP"),
    ({"response_time_ms": "-1"}, "INVALID_RESPONSE_TIME_MS"),
    ({"response_time_ms": "abc"}, "INVALID_RESPONSE_TIME_MS"),
    ({"region": "Atlantis"}, "UNKNOWN_REGION"),
    ({"status": "MAYBE"}, "UNKNOWN_STATUS"),
    ({"failure_reason": "Timeout"}, "SUCCESS_WITH_FAILURE_REASON"),
    ({"region": None, "status": ""}, "MISSING_REGION;MISSING_STATUS"),
])
def test_invalid_rows_are_quarantined_with_reasons(cfg, land, sql, change, reason):
    land(change, {"event_id": "EVT2"})
    result = pipeline.run(cfg)
    assert (result["inserted"], result["quarantined"]) == (1, 1)
    assert sql("SELECT reasons FROM quarantine.events") == [(reason,)]


def test_malformed_line_keeps_its_original_text(cfg, land, sql):
    land({}, '{"event_id": "EVT_TRUNC')
    pipeline.run(cfg)
    assert sql("SELECT reasons, raw_record FROM quarantine.events") == [("MALFORMED_RECORD", '{"event_id": "EVT_TRUNC')]


def test_failure_without_reason_is_kept_as_other(cfg, land, sql):
    land({"status": "FAILURE"})
    pipeline.run(cfg)
    assert sql("SELECT status, failure_reason FROM silver.events") == [("FAILURE", "Other")]


def test_duplicates_are_dropped_and_conflicts_quarantined(cfg, land, sql):
    land({}, {"region": " BIHAR "}, {"response_time_ms": "999"})
    first = pipeline.run(cfg)
    assert (first["inserted"], first["duplicates"], first["quarantined"]) == (1, 1, 1)
    land({}, {"response_time_ms": "777"}, name="events_20261221T1800_Service_B.json")
    second = pipeline.run(cfg)
    assert (second["inserted"], second["duplicates"], second["quarantined"]) == (0, 1, 1)
    assert sql("SELECT response_time_ms FROM silver.events") == [(250,)]
    assert sql("SELECT DISTINCT reasons FROM quarantine.events") == [("EVENT_ID_CONFLICT",)]


def test_same_content_under_another_name_is_skipped(cfg, land):
    land({})
    pipeline.run(cfg)
    land({}, name="copy_of_events.json")
    result = pipeline.run(cfg)
    assert (result["files_processed"], result["files_skipped"]) == (0, 2)


def test_unreadable_files_are_rejected_without_stopping_the_run(cfg, land, sql):
    (cfg.landing / "a.csv").write_text("event_id,status\nEVT9,SUCCESS\n")
    (cfg.landing / "b.csv").write_text("")
    (cfg.landing / "c.json").write_bytes(b"\xff\xfe\x00bad")
    land({})
    result = pipeline.run(cfg)
    assert (result["files_rejected"], result["inserted"]) == (3, 1)
    assert sql("SELECT count(*) FROM meta.files WHERE status = 'REJECTED' AND error IS NOT NULL") == [(3,)]


def test_json_array_and_csv_are_accepted(cfg):
    (cfg.landing / "events_20261221T1200_x.json").write_text(json.dumps([{**GOOD, "response_time_ms": 250}]))
    row = {**GOOD, "event_id": "EVT2", "failure_reason": ""}
    pd.DataFrame([row]).to_csv(cfg.landing / "events_20261221T1200_y.csv", index=False)
    assert pipeline.run(cfg)["inserted"] == 2


def test_late_event_refreshes_only_its_own_hour(cfg, land, sql):
    land({}, {"event_id": "EVT2", "event_timestamp": "2026-12-21 11:05:00"})
    assert pipeline.run(cfg)["hours_refreshed"] == 2
    land({"event_id": "EVT3"}, name="events_20261222T1200_Service_B.json")
    result = pipeline.run(cfg)
    assert (result["late"], result["hours_refreshed"]) == (1, 1)
    assert sql("SELECT hour(event_hour), sum(events) FROM gold.hourly_metrics GROUP BY 1 ORDER BY 1") == [(10, 2), (11, 1)]


def test_crash_before_publishing_is_repaired_by_the_next_run(cfg, land, sql, monkeypatch):
    land({})
    with monkeypatch.context() as m:
        m.setattr(warehouse, "publish", lambda *a: (_ for _ in ()).throw(OSError("disk full")))
        with pytest.raises(OSError):
            pipeline.run(cfg)
    assert sql("SELECT status, error FROM meta.runs") == [("FAILED", "OSError: disk full")]
    assert pipeline.run(cfg)["hours_refreshed"] == 1
    assert len(pd.read_parquet(next(cfg.silver.glob("*/*.parquet")))) == 1
    assert sql("SELECT sum(events) FROM gold.hourly_metrics") == [(1,)]


def test_failed_load_leaves_no_partial_rows(cfg, land, sql, monkeypatch):
    land({}, {"event_id": ""})
    with monkeypatch.context() as m:
        m.setattr(pipeline, "_record_file", lambda *a: (_ for _ in ()).throw(RuntimeError("boom")))
        with pytest.raises(RuntimeError):
            pipeline.run(cfg)
    assert sql("SELECT (SELECT count(*) FROM silver.events), (SELECT count(*) FROM quarantine.events)") == [(0, 0)]
    assert pipeline.run(cfg)["inserted"] == 1


def test_end_to_end_matches_what_the_generator_injected(cfg, sql):
    truth = generate(cfg, events=60000, days=7, end="2026-12-21")
    result = pipeline.run(cfg)
    assert result["rows_read"] == truth["rows_written"]
    assert result["inserted"] == truth["valid_events"]
    assert result["duplicates"] == truth["duplicates"]
    assert result["late"] == truth["late_events"]
    assert result["quarantined"] == truth["defective_events"] + truth["id_conflicts"] + truth["malformed_lines"]
    assert sql("SELECT sum(events) FROM gold.hourly_metrics") == [(truth["valid_events"],)]
    assert sql("SELECT sum(failures) FROM gold.hourly_failures") == sql(
        "SELECT count(*) FROM silver.events WHERE status = 'FAILURE'")

    # Every incident hour is flagged. A failing service also lifts the failure rate of the
    # regions it serves, so extra alerts are allowed, but only while an incident is under way.
    expected = {(h.to_pydatetime(), i["kind"], i["value"]) for i in truth["incidents"]
                for h in pd.date_range(i["start"], i["end"], freq="h", inclusive="left")}
    alerts = set(sql("SELECT event_hour, alert_type, dimension_value FROM gold.alerts"))
    assert expected <= alerts
    assert {hour for hour, _, _ in alerts} == {hour for hour, _, _ in expected}

    # Running again changes nothing; rebuilding from bronze gives the same silver.
    before = sql(SILVER)
    again = pipeline.run(cfg)
    assert (again["files_processed"], again["hours_refreshed"]) == (0, 0)
    assert sql(SILVER) == before
    pipeline.run(cfg, rebuild=True)
    assert sql(SILVER) == before

    more = generate(cfg, append=True)
    assert pipeline.run(cfg)["inserted"] == more["valid_events"]
