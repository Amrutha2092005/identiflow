"""Finds new files in landing and stores them unchanged (as text) in bronze."""
import csv
import hashlib
import io
import json
import os
import re
from dataclasses import dataclass
from pathlib import Path

import pandas as pd

from src.config import COLUMNS, Config

_ARRIVAL = re.compile(r"(\d{8}T\d{4})")


class FileRejected(Exception):
    """The file as a whole cannot be read as event data."""


@dataclass(frozen=True)
class LandedFile:
    path: Path
    file_hash: str
    received_at: pd.Timestamp


def _arrival_time(path: Path, tz: str) -> pd.Timestamp:
    """Arrival time from the file name, else its modification time."""
    if m := _ARRIVAL.search(path.name):
        parsed = pd.to_datetime(m.group(1), format="%Y%m%dT%H%M", errors="coerce")
        if not pd.isna(parsed):
            return parsed
    return pd.Timestamp(path.stat().st_mtime, unit="s", tz="UTC").tz_convert(tz).tz_localize(None)


def discover(cfg: Config, known_hashes: set[str]) -> tuple[list[LandedFile], int]:
    """New files in arrival order, and how many were already processed."""
    new, skipped, seen = [], 0, set(known_hashes)
    for path in sorted(cfg.landing.iterdir()):
        if path.suffix.lower() not in (".csv", ".json"):
            continue  # includes *.tmp files that are still being written
        digest = hashlib.sha256(path.read_bytes()).hexdigest()
        if digest in seen:
            skipped += 1
            continue
        seen.add(digest)
        new.append(LandedFile(path, digest, _arrival_time(path, cfg["timezone"])))
    return sorted(new, key=lambda f: (f.received_at, f.path.name)), skipped


def _text(value) -> str | None:
    if value is None:
        return None
    return value if isinstance(value, str) else json.dumps(value)


def _parse_csv(text: str) -> list[dict]:
    reader = csv.reader(io.StringIO(text))
    header = [h.strip() for h in next(reader, [])]
    if missing := [c for c in COLUMNS if c not in header]:
        raise FileRejected(f"missing columns: {', '.join(missing)}")
    records = []
    for values in reader:
        if not values:
            continue
        ok = len(values) == len(header)
        rec = dict(zip(header, values)) if ok else {}
        records.append({**{c: rec.get(c) for c in COLUMNS}, "_malformed": None if ok else ",".join(values)})
    return records


def _parse_json(text: str) -> list[dict]:
    """JSON lines, or a single JSON array of objects."""
    if text.lstrip().startswith("["):
        try:
            items = [(json.dumps(i), i) for i in json.loads(text)]
        except json.JSONDecodeError as e:
            raise FileRejected(f"invalid JSON: {e}") from e
    else:
        items = []
        for line in filter(str.strip, text.split("\n")):
            try:
                items.append((line, json.loads(line)))
            except json.JSONDecodeError:
                items.append((line, None))
    records = []
    for source, item in items:
        ok = isinstance(item, dict)
        records.append({**{c: _text(item.get(c)) if ok else None for c in COLUMNS},
                        "_malformed": None if ok else source})
    if not any(r["_malformed"] is None for r in records):
        raise FileRejected("no readable JSON records")
    return records


def read_raw(file: LandedFile) -> pd.DataFrame:
    try:
        text = file.path.read_text(encoding="utf-8-sig")
    except UnicodeDecodeError as e:
        raise FileRejected(f"not UTF-8: {e}") from e
    try:
        records = _parse_csv(text) if file.path.suffix.lower() == ".csv" else _parse_json(text)
    except csv.Error as e:
        raise FileRejected(f"invalid CSV: {e}") from e
    df = pd.DataFrame(records, columns=[*COLUMNS, "_malformed"], dtype=object)
    df["_row_number"] = range(1, len(df) + 1)
    df["_source_file"] = file.path.name
    df["_file_hash"] = file.file_hash
    df["_received_at"] = file.received_at
    return df


def write_bronze(cfg: Config, file: LandedFile, raw: pd.DataFrame) -> Path:
    """Write once. The name is derived from the content, so a retry finds the same file."""
    target = cfg.bronze / f"{file.path.stem}__{file.file_hash[:12]}.parquet"
    if not target.exists():
        tmp = target.with_suffix(".tmp")
        typed = raw.astype({c: "string" for c in [*COLUMNS, "_malformed"]})
        typed.to_parquet(tmp, index=False)
        os.replace(tmp, target)
    return target
