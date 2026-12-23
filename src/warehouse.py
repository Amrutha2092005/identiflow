"""DuckDB warehouse: connection, named SQL, silver loading and Parquet publishing."""
import json
import os
import re
import shutil
from pathlib import Path

import duckdb
import pandas as pd

from src.config import COLUMNS, ROOT, Config


def load_queries(path: Path = ROOT / "sql" / "analytics.sql") -> dict[str, str]:
    parts = re.split(r"^-- name: (\w+)\s*$", path.read_text(encoding="utf-8"), flags=re.M)
    return {name: body.strip().rstrip(";") for name, body in zip(parts[1::2], parts[2::2])}


def connect(cfg: Config) -> duckdb.DuckDBPyConnection:
    con = duckdb.connect(str(cfg.warehouse))
    con.execute((ROOT / "sql" / "schema.sql").read_text(encoding="utf-8"))
    return con


def load_batch(con, raw: pd.DataFrame, std: pd.DataFrame, reasons: pd.Series, run_id: str,
               now: pd.Timestamp, late_after: int) -> dict:
    """Load one file. Must run inside the caller's transaction.

    Valid rows are split three ways by event_id: unseen ids are inserted, repeats with
    the same content are counted and dropped, and repeats with different content are
    quarantined, because silently keeping either version would hide a source problem.
    """
    batch = std.copy()
    batch["response_time_ms"] = batch.response_time_ms.where(reasons == "")
    batch["reasons"] = reasons
    batch["row_number"] = raw["_row_number"]
    lateness = raw["_received_at"] - std.event_timestamp
    batch["is_late"] = (lateness > pd.Timedelta(minutes=late_after)).fillna(False)
    raw_json = [json.dumps(r) if r["_malformed"] is None or pd.isna(r["_malformed"]) else r["_malformed"]
                for r in raw[[*COLUMNS, "_malformed"]].astype(object).where(raw.notna(), None).to_dict("records")]
    batch["raw_record"] = raw_json
    file_hash, source_file = raw["_file_hash"].iloc[0], raw["_source_file"].iloc[0]

    con.register("batch_df", batch)
    con.execute("""
        CREATE OR REPLACE TEMP TABLE batch AS
        WITH hashed AS (
            SELECT *, CASE WHEN reasons = '' THEN md5(concat_ws('|', event_timestamp, authentication_type,
                service_id, region, status, response_time_ms::INTEGER, coalesce(failure_reason, ''),
                source_system)) END AS payload_hash
            FROM batch_df
        ), ranked AS (
            SELECT h.*, s.payload_hash AS silver_hash,
                   row_number() OVER w AS occurrence, first_value(h.payload_hash) OVER w AS first_hash
            FROM hashed h
            LEFT JOIN silver.events s ON h.reasons = '' AND s.event_id = h.event_id
            WINDOW w AS (PARTITION BY h.reasons = '', h.event_id ORDER BY h.row_number)
        )
        SELECT *, CASE
            WHEN reasons <> '' THEN 'quarantine'
            WHEN silver_hash IS NULL AND occurrence = 1 THEN 'insert'
            WHEN payload_hash = coalesce(silver_hash, first_hash) THEN 'duplicate'
            ELSE 'conflict' END AS outcome
        FROM ranked
    """)
    con.unregister("batch_df")

    con.execute("""
        INSERT INTO silver.events
        SELECT event_id, event_timestamp, authentication_type, service_id, region, status,
               response_time_ms::INTEGER, failure_reason, source_system, is_late, payload_hash, ?, row_number, ?
        FROM batch WHERE outcome = 'insert'
    """, [file_hash, run_id])
    con.execute("""
        INSERT INTO quarantine.events
        SELECT ?, row_number, ?, CASE WHEN outcome = 'conflict' THEN 'EVENT_ID_CONFLICT' ELSE reasons END,
               raw_record, ?, ?
        FROM batch WHERE outcome IN ('quarantine', 'conflict')
    """, [file_hash, source_file, run_id, now])
    con.execute("""
        INSERT INTO meta.dirty_hours
        SELECT DISTINCT date_trunc('hour', event_timestamp) FROM batch WHERE outcome = 'insert'
        ON CONFLICT DO NOTHING
    """)
    inserted, duplicates, quarantined, late = con.execute("""
        SELECT count(*) FILTER (outcome = 'insert'), count(*) FILTER (outcome = 'duplicate'),
               count(*) FILTER (outcome IN ('quarantine', 'conflict')),
               count(*) FILTER (outcome = 'insert' AND is_late)
        FROM batch
    """).fetchone()
    if inserted + duplicates + quarantined != len(raw):
        raise RuntimeError(f"{source_file}: {len(raw)} rows read but only "
                           f"{inserted + duplicates + quarantined} accounted for")
    return {"rows_read": len(raw), "inserted": inserted, "duplicates": duplicates,
            "quarantined": quarantined, "late": late}


def _export(con, query: str, target: Path) -> None:
    target.parent.mkdir(parents=True, exist_ok=True)
    tmp = target.with_suffix(".tmp")
    con.execute(f"COPY ({query}) TO '{str(tmp).replace(chr(39), chr(39) * 2)}' (FORMAT parquet)")
    os.replace(tmp, target)


def publish(con, cfg: Config) -> None:
    """Write Parquet copies for readers. The dashboard uses only these, so it never
    competes with the pipeline for the DuckDB file lock."""
    dates = con.execute("SELECT DISTINCT event_hour::DATE FROM meta.dirty_hours ORDER BY 1").fetchall()
    for (day,) in dates:
        _export(con, f"SELECT * FROM silver.events WHERE event_timestamp::DATE = DATE '{day}' ORDER BY event_timestamp",
                cfg.silver / f"event_date={day}" / "events.parquet")
    for table in ("hourly_metrics", "hourly_failures", "hourly_health", "alerts"):
        _export(con, f"SELECT * FROM gold.{table} ORDER BY ALL", cfg.gold / f"{table}.parquet")
    _export(con, "SELECT * FROM quarantine.events ORDER BY ALL", cfg.quarantine / "events.parquet")
    publish_history(con, cfg)


def publish_history(con, cfg: Config) -> None:
    _export(con, "SELECT * FROM meta.runs ORDER BY started_at", cfg.gold / "pipeline_runs.parquet")
    _export(con, "SELECT * FROM meta.files ORDER BY processed_at", cfg.gold / "pipeline_files.parquet")


def clear_outputs(cfg: Config, folders: list[Path]) -> None:
    for folder in folders:
        for item in folder.iterdir():
            if item.name != ".gitkeep":
                shutil.rmtree(item) if item.is_dir() else item.unlink()
