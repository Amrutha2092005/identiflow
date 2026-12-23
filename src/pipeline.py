"""Pipeline entry point: run once, watch for new files, rebuild from bronze, or reset."""
import argparse
import logging
import time
import uuid
from contextlib import contextmanager

import pandas as pd

from src import aggregation, ingestion, monitoring, warehouse
from src.config import Config, load_config
from src.transformation import standardize
from src.validation import validate

log = logging.getLogger("identiflow")
COUNTERS = ["rows_read", "inserted", "duplicates", "quarantined", "late"]


@contextmanager
def transaction(con):
    con.execute("BEGIN")
    try:
        yield
    except BaseException:
        con.execute("ROLLBACK")
        raise
    con.execute("COMMIT")


def _now(cfg: Config) -> pd.Timestamp:
    return pd.Timestamp.now(tz=cfg["timezone"]).tz_localize(None).floor("us")


def _record_file(con, file_hash, name, status, counts, error, run_id, now) -> None:
    con.execute("INSERT INTO meta.files VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                [file_hash, name, status, *(counts[c] for c in COUNTERS), error, run_id, now])


def process_raw(con, cfg: Config, raw: pd.DataFrame, run_id: str) -> dict:
    """Bronze to silver for one file, committed as a unit with its manifest entry."""
    std = standardize(raw, cfg)
    reasons = validate(raw, std, cfg)
    now = _now(cfg)
    with transaction(con):
        counts = warehouse.load_batch(con, raw, std, reasons, run_id, now, cfg["validation"]["late_after_minutes"])
        _record_file(con, raw["_file_hash"].iloc[0], raw["_source_file"].iloc[0], "PROCESSED", counts, None, run_id, now)
    return counts


def _ingest_landing(con, cfg: Config, run_id: str, totals: dict) -> None:
    known = {h for (h,) in con.execute("SELECT file_hash FROM meta.files").fetchall()}
    files, totals["files_skipped"] = ingestion.discover(cfg, known)
    for file in files:
        try:
            raw = ingestion.read_raw(file)
            if raw.empty:
                raise ingestion.FileRejected("no records")
        except ingestion.FileRejected as e:
            log.warning("rejected %s: %s", file.path.name, e)
            _record_file(con, file.file_hash, file.path.name, "REJECTED", dict.fromkeys(COUNTERS, 0), str(e), run_id, _now(cfg))
            totals["files_rejected"] += 1
            continue
        ingestion.write_bronze(cfg, file, raw)
        _add(totals, process_raw(con, cfg, raw, run_id))


def _replay_bronze(con, cfg: Config, run_id: str, totals: dict) -> None:
    """Rebuild silver from bronze, in the original arrival order."""
    frames = [pd.read_parquet(p) for p in cfg.bronze.glob("*.parquet")]
    frames.sort(key=lambda r: (r["_received_at"].iloc[0], r["_source_file"].iloc[0]))
    with transaction(con):
        for table in ("silver.events", "quarantine.events", "gold.hourly_metrics", "gold.hourly_failures",
                      "gold.hourly_health", "gold.alerts", "meta.dirty_hours"):
            con.execute(f"DELETE FROM {table}")
        con.execute("DELETE FROM meta.files WHERE status = 'PROCESSED'")
    warehouse.clear_outputs(cfg, [cfg.silver])
    for raw in frames:
        _add(totals, process_raw(con, cfg, raw, run_id))


def _add(totals: dict, counts: dict) -> None:
    totals["files_processed"] += 1
    for c in COUNTERS:
        totals[c] += counts[c]


def run(cfg: Config, rebuild: bool = False) -> dict:
    con = warehouse.connect(cfg)
    run_id = uuid.uuid4().hex[:12]
    totals = dict.fromkeys(["files_processed", "files_skipped", "files_rejected", *COUNTERS, "hours_refreshed", "alerts"], 0)
    # Only one process can hold the DuckDB file, so any other RUNNING row is a crashed run.
    con.execute("UPDATE meta.runs SET status = 'FAILED', error = 'process ended unexpectedly' WHERE status = 'RUNNING'")
    con.execute("INSERT INTO meta.runs (run_id, started_at, status) VALUES (?, ?, 'RUNNING')", [run_id, _now(cfg)])
    status, error = "SUCCESS", None
    try:
        (_replay_bronze if rebuild else _ingest_landing)(con, cfg, run_id, totals)
        with transaction(con):
            totals["hours_refreshed"] = aggregation.refresh_gold(con)
            totals["alerts"] = monitoring.detect(con, cfg)
        warehouse.publish(con, cfg)
        con.execute("DELETE FROM meta.dirty_hours")
    except BaseException as e:
        status, error = "FAILED", f"{type(e).__name__}: {e}"
        raise
    finally:
        assignments = ", ".join(f"{k} = ?" for k in totals)
        con.execute(f"UPDATE meta.runs SET finished_at = ?, status = ?, error = ?, {assignments} WHERE run_id = ?",
                    [_now(cfg), status, error, *totals.values(), run_id])
        warehouse.publish_history(con, cfg)
        con.close()
    log.info("run %s: %s", run_id, ", ".join(f"{k}={v}" for k, v in totals.items()))
    return {"run_id": run_id, "status": status, **totals}


def watch(cfg: Config, interval: int) -> None:
    log.info("watching %s every %ss (Ctrl+C to stop)", cfg.landing, interval)
    while True:
        try:
            con = warehouse.connect(cfg)
            known = {h for (h,) in con.execute("SELECT file_hash FROM meta.files").fetchall()}
            pending = con.execute("SELECT count(*) FROM meta.dirty_hours").fetchone()[0]
            con.close()
            if pending or ingestion.discover(cfg, known)[0]:
                run(cfg)
        except Exception:
            log.exception("run failed; retrying in %ss", interval)
        time.sleep(interval)


def reset(cfg: Config) -> None:
    warehouse.clear_outputs(cfg, [cfg.landing, cfg.bronze, cfg.silver, cfg.gold, cfg.quarantine])
    for path in (cfg.warehouse, cfg.warehouse.with_name(cfg.warehouse.name + ".wal"), cfg.data / "generator_truth.json"):
        path.unlink(missing_ok=True)
    log.info("cleared %s", cfg.data)


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    p = argparse.ArgumentParser(description=__doc__)
    sub = p.add_subparsers(dest="command")
    sub.add_parser("run", help="process new files once (default)")
    w = sub.add_parser("watch", help="keep processing new files as they land")
    w.add_argument("--interval", type=int, default=30, help="seconds between checks")
    sub.add_parser("rebuild", help="rebuild silver and gold from bronze")
    sub.add_parser("reset", help="delete all generated data")
    a = p.parse_args()
    cfg = load_config()
    if a.command == "watch":
        try:
            watch(cfg, a.interval)
        except KeyboardInterrupt:
            log.info("stopped")
    elif a.command == "reset":
        reset(cfg)
    else:
        run(cfg, rebuild=a.command == "rebuild")


if __name__ == "__main__":
    main()
