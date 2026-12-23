"""Configuration loading and path layout."""
import os
from dataclasses import dataclass
from pathlib import Path

import yaml

ROOT = Path(__file__).resolve().parent.parent

COLUMNS = [
    "event_id", "event_timestamp", "authentication_type", "service_id", "region",
    "status", "response_time_ms", "failure_reason", "source_system",
]


@dataclass(frozen=True)
class Config:
    data: Path
    raw: dict

    def __getitem__(self, key):
        return self.raw[key]

    @property
    def landing(self) -> Path:
        return self.data / "landing"

    @property
    def bronze(self) -> Path:
        return self.data / "bronze"

    @property
    def silver(self) -> Path:
        return self.data / "silver"

    @property
    def gold(self) -> Path:
        return self.data / "gold"

    @property
    def quarantine(self) -> Path:
        return self.data / "quarantine"

    @property
    def warehouse(self) -> Path:
        return self.data / "identiflow.duckdb"


def load_config(data_dir: str | Path | None = None, path: Path = ROOT / "config" / "config.yaml") -> Config:
    raw = yaml.safe_load(Path(path).read_text(encoding="utf-8"))
    data = Path(data_dir or os.environ.get("IDENTIFLOW_DATA_DIR") or raw["data_dir"])
    if not data.is_absolute():
        data = ROOT / data
    cfg = Config(data=data, raw=raw)
    for folder in (cfg.landing, cfg.bronze, cfg.silver, cfg.gold, cfg.quarantine):
        folder.mkdir(parents=True, exist_ok=True)
    return cfg
