"""Synthetic authentication event generator.

Writes one file per source system per batch into data/landing, with realistic daily
traffic, known defects and (for windows of six or more days) three known incidents. What was
injected is recorded in data/generator_truth.json so tests can check the pipeline
against it. No personal or identity data is produced.
"""
import argparse
import csv
import io
import json
import os
from pathlib import Path

import numpy as np
import pandas as pd

from src.config import COLUMNS, Config, load_config

# Relative traffic by hour of day.
HOURLY_TRAFFIC = np.array([
    0.10, 0.06, 0.05, 0.05, 0.08, 0.20, 0.45, 0.75, 1.10, 1.55, 1.80, 1.85,
    1.65, 1.50, 1.55, 1.60, 1.50, 1.30, 1.10, 0.95, 0.75, 0.55, 0.35, 0.20,
])
AUTH_MIX = {"OTP": 0.42, "FINGERPRINT": 0.30, "FACE": 0.13, "IRIS": 0.08, "DEMOGRAPHIC": 0.07}
MEDIAN_LATENCY = {"OTP": 170, "FINGERPRINT": 130, "FACE": 190, "IRIS": 160, "DEMOGRAPHIC": 85}
REGION_WEIGHT = {
    "Uttar Pradesh": 16, "Maharashtra": 13, "Bihar": 12, "West Bengal": 9, "Tamil Nadu": 8, "Rajasthan": 8,
    "Karnataka": 7, "Gujarat": 7, "Andhra Pradesh": 6, "Jharkhand": 5, "Delhi": 5, "Kerala": 4,
}
REASON_MIX = {"Timeout": 0.40, "Validation": 0.30, "Service error": 0.20, "Other": 0.10}


def _pick(rng, weights: dict, n: int) -> np.ndarray:
    p = np.array(list(weights.values()), dtype=float)
    return rng.choice(np.array(list(weights), dtype=object), size=n, p=p / p.sum())


def plan_incidents(start: pd.Timestamp, end: pd.Timestamp) -> list[dict]:
    first = start.normalize()
    if end - start < pd.Timedelta(days=6):
        return []
    at = lambda day, hour: first + pd.Timedelta(days=day, hours=hour)  # noqa: E731
    return [
        {"kind": "FAILURE_RATE", "dimension": "service_id", "value": "SVC003", "start": at(3, 11), "end": at(3, 14)},
        {"kind": "LATENCY", "dimension": "service_id", "value": "SVC006", "start": at(4, 15), "end": at(4, 17)},
        {"kind": "FAILURE_RATE", "dimension": "region", "value": "Bihar", "start": at(5, 10), "end": at(5, 12)},
    ]


def build_events(cfg: Config, rng, n: int, start: pd.Timestamp, end: pd.Timestamp, first_id: int,
                 incidents: list[dict]) -> pd.DataFrame:
    """Clean, typed events ordered by time."""
    ref, gen = cfg["reference"], cfg["generator"]
    hours = pd.date_range(start, end, freq="h", inclusive="left")
    weight = HOURLY_TRAFFIC[hours.hour] * np.where(hours.dayofweek >= 5, 0.7, 1.0)
    picked = np.sort(rng.choice(len(hours), size=n, p=weight / weight.sum()))
    ts = hours[picked] + pd.to_timedelta(rng.integers(0, 3600, n), unit="s")
    df = pd.DataFrame({
        "event_timestamp": np.sort(ts.to_numpy()),
        "authentication_type": _pick(rng, AUTH_MIX, n),
        "service_id": rng.choice(np.array(ref["services"], dtype=object), n),
        "region": _pick(rng, {r: REGION_WEIGHT.get(r, 5) for r in ref["regions"]}, n),
        "source_system": rng.choice(np.array(ref["source_systems"], dtype=object), n),
    })
    df.insert(0, "event_id", [f"EVT{i}" for i in range(first_id, first_id + n)])

    fail_p = np.full(n, gen["failure_rate"])
    slow = np.ones(n)
    in_failure_incident = np.zeros(n, dtype=bool)
    for inc in incidents:
        hit = ((df[inc["dimension"]] == inc["value"]) & (df.event_timestamp >= inc["start"])
               & (df.event_timestamp < inc["end"])).to_numpy()
        if inc["kind"] == "FAILURE_RATE":
            fail_p[hit] = 0.35
            in_failure_incident |= hit
        else:
            slow[hit] = 2.8

    failed = rng.random(n) < fail_p
    reason = _pick(rng, REASON_MIX, n)
    reason[in_failure_incident & (rng.random(n) < 0.8)] = "Timeout"
    latency = df.authentication_type.map(MEDIAN_LATENCY).to_numpy(float) * rng.lognormal(0, 0.35, n) * slow
    timed_out = failed & (reason == "Timeout")
    latency[timed_out] = rng.uniform(1500, 3000, timed_out.sum())

    df["status"] = np.where(failed, "FAILURE", "SUCCESS")
    df["response_time_ms"] = np.maximum(latency.round(), 5).astype(int)
    df["failure_reason"] = np.where(failed, reason, "")
    return df[COLUMNS]


def _format_timestamps(df: pd.DataFrame, tz: str) -> pd.Series:
    """Each source system has its own timestamp convention."""
    ts = df.event_timestamp
    out = ts.dt.strftime("%Y-%m-%d %H:%M:%S").astype(object)
    b, c = df.source_system == "Service_B", df.source_system == "Service_C"
    out[b] = ts[b].dt.strftime("%d/%m/%Y %H:%M:%S")
    out[c] = ts[c].dt.tz_localize(tz).dt.tz_convert("UTC").dt.strftime("%Y-%m-%dT%H:%M:%SZ")
    return out


def _messy(row: dict, choice: int) -> None:
    """Defects that standardization is expected to repair."""
    if choice == 0:
        row["status"] = {"SUCCESS": "ok", "FAILURE": "Failed"}[row["status"]]
    elif choice == 1:
        row["region"] = f"  {row['region'].upper()} "
    elif choice == 2:
        row["authentication_type"] = row["authentication_type"].lower()
    elif choice == 3:
        row["response_time_ms"] = f"{row['response_time_ms']} ms"
    else:
        row["service_id"] = row["service_id"].lower()


def dirty_events(cfg: Config, rng, clean: pd.DataFrame, end: pd.Timestamp) -> tuple[pd.DataFrame, dict]:
    """Turn clean events into raw string records with injected defects and arrival times."""
    dirty, n = cfg["generator"]["dirty"], len(clean)
    batch = pd.Timedelta(hours=cfg["generator"]["batch_hours"])

    received = clean.event_timestamp.dt.floor(batch) + batch
    delayed = rng.random(n) < dirty["delayed"]
    received = received.where(~delayed, received + batch * pd.Series(rng.integers(1, 4, n)))
    received = received.clip(upper=end)

    raw = clean.copy()
    raw["event_timestamp"] = _format_timestamps(clean, cfg["timezone"])
    raw["response_time_ms"] = raw.response_time_ms.astype(str)
    rows = raw.astype(object).to_dict("records")

    # Each event gets at most one unrecoverable defect.
    kinds = ["missing_value", "invalid_timestamp", "future_timestamp", "invalid_latency", "unknown_auth_type"]
    edges = np.cumsum([dirty[k] for k in kinds])
    defect = np.searchsorted(edges, rng.random(n), side="right")
    required = [c for c in COLUMNS if c != "failure_reason"]
    for i in np.flatnonzero(defect < len(kinds)):
        kind, row = kinds[defect[i]], rows[i]
        if kind == "missing_value":
            row[rng.choice(required)] = ""
        elif kind == "invalid_timestamp":
            row["event_timestamp"] = rng.choice(["not-a-date", "2026-13-45 99:99:99", "0000-00-00 00:00:00"])
        elif kind == "future_timestamp":
            row["event_timestamp"] = "2099-01-01 00:00:00"
        elif kind == "invalid_latency":
            row["response_time_ms"] = rng.choice(["-40", "abc", "9999999"])
        else:
            row["authentication_type"] = "PASSWORD"
    valid = np.flatnonzero(defect == len(kinds))
    for i in valid[rng.random(len(valid)) < dirty["messy_format"]]:
        _messy(rows[i], int(rng.integers(5)))

    out = pd.DataFrame(rows, columns=COLUMNS)
    out["_received"], out["_source"] = received, clean.source_system

    again = out.iloc[valid[rng.random(len(valid)) < dirty["duplicate"]]].copy()
    again["_received"] = (again["_received"] + batch * rng.integers(0, 2, len(again))).clip(upper=end)
    conflict = out.iloc[valid[rng.random(len(valid)) < dirty["id_conflict"]]].copy()
    conflict["response_time_ms"] = "59999"

    late = (received - clean.event_timestamp) > pd.Timedelta(minutes=cfg["validation"]["late_after_minutes"])
    truth = {
        "generated_events": n,
        "valid_events": len(valid),
        "defective_events": n - len(valid),
        "duplicates": len(again),
        "id_conflicts": len(conflict),
        "late_events": int(late.iloc[valid].sum()),
    }
    return pd.concat([out, again, conflict], ignore_index=True), truth


def _write_atomic(path: Path, text: str) -> None:
    tmp = path.with_name(path.name + ".tmp")
    tmp.write_text(text, encoding="utf-8", newline="")
    os.replace(tmp, path)


def write_files(cfg: Config, rng, raw: pd.DataFrame) -> tuple[int, int]:
    """CSV for Service_A and Service_C, JSON lines for the others."""
    files = malformed = 0
    rate = cfg["generator"]["dirty"]["malformed_line"]
    for (received, source), part in raw.groupby(["_received", "_source"], sort=True):
        records = part[COLUMNS].to_dict("records")
        broken = int(rng.binomial(len(records), rate))
        name = f"events_{received:%Y%m%dT%H%M}_{source}"
        if source in ("Service_A", "Service_C"):
            buf = io.StringIO()
            writer = csv.DictWriter(buf, COLUMNS, lineterminator="\n")
            writer.writeheader()
            writer.writerows(records)
            _write_atomic(cfg.landing / f"{name}.csv", buf.getvalue() + "EVT_TRUNCATED,2026-\n" * broken)
        else:
            lines = [json.dumps({k: (v if v != "" else None) for k, v in r.items()}) for r in records]
            _write_atomic(cfg.landing / f"{name}.json", "\n".join(lines + ['{"event_id": "EVT_TRUNC'] * broken) + "\n")
        files += 1
        malformed += broken
    return files, malformed


def generate(cfg: Config, events: int | None = None, days: float | None = None, seed: int | None = None,
             end: str | None = None, append: bool = False) -> dict:
    gen = cfg["generator"]
    state_path = cfg.data / "generator_truth.json"
    batch = pd.Timedelta(hours=gen["batch_hours"])
    seed = gen["seed"] if seed is None else seed

    if append:
        if not state_path.exists():
            raise SystemExit("Nothing to append to. Run the generator without --append first.")
        state = json.loads(state_path.read_text(encoding="utf-8"))
        start, first_id = pd.Timestamp(state["end"]), state["next_id"]
        stop = start + (pd.Timedelta(days=days) if days else batch).ceil(batch)
        # Keep the configured average daily volume, shaped by the hours this window covers.
        hours = pd.date_range(start, stop, freq="h", inclusive="left").hour
        n = events or max(1, round(gen["events"] / gen["days"] * HOURLY_TRAFFIC[hours].sum() / HOURLY_TRAFFIC.sum()))
        seed = first_id
    else:
        if any(p.suffix in (".csv", ".json") for p in cfg.landing.iterdir()):
            raise SystemExit(f"{cfg.landing} already has event files. Use --append for new arrivals, or run "
                             "'python -m src.pipeline reset' to start over.")
        now = pd.Timestamp.now(tz=cfg["timezone"]).tz_localize(None)
        stop = pd.Timestamp(end or now).floor(batch)
        start = stop - pd.Timedelta(days=days or gen["days"]).ceil(batch)
        n, first_id = events or gen["events"], 10001

    rng = np.random.default_rng(seed)
    incidents = plan_incidents(start, stop)
    clean = build_events(cfg, rng, n, start, stop, first_id, incidents)
    raw, truth = dirty_events(cfg, rng, clean, stop)
    files, malformed = write_files(cfg, rng, raw)
    truth.update(
        files=files, malformed_lines=malformed, rows_written=len(raw) + malformed,
        start=str(start), end=str(stop), next_id=first_id + n,
        incidents=[{**i, "start": str(i["start"]), "end": str(i["end"])} for i in incidents],
    )
    _write_atomic(state_path, json.dumps(truth, indent=2))
    return truth


def main() -> None:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--events", type=int, help="number of events (default: config volume)")
    p.add_argument("--days", type=float, help="length of the time window")
    p.add_argument("--end", help="end of the window, e.g. 2026-12-21 (default: now)")
    p.add_argument("--seed", type=int)
    p.add_argument("--append", action="store_true", help="add the next batch after the previous window")
    a = p.parse_args()
    truth = generate(load_config(), a.events, a.days, a.seed, a.end, a.append)
    print(json.dumps(truth, indent=2))


if __name__ == "__main__":
    main()
