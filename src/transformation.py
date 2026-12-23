"""Standardizes raw text into typed columns. Values that cannot be parsed become null;
deciding whether that is acceptable is left to validation."""
import pandas as pd

from src.config import Config

_LOCAL_FORMATS = ["%Y-%m-%d %H:%M:%S", "%Y-%m-%dT%H:%M:%S", "%d/%m/%Y %H:%M:%S"]


def parse_timestamps(raw: pd.Series, tz: str) -> pd.Series:
    """Accepts local ISO, day-first, ISO with offset or Z, and epoch seconds or millis."""
    s = raw.astype("string").str.strip()
    out = pd.Series(pd.NaT, index=s.index, dtype="datetime64[us]")
    for fmt in _LOCAL_FORMATS:
        out = out.fillna(pd.to_datetime(s, format=fmt, errors="coerce").astype("datetime64[us]"))

    def to_local(utc: pd.Series) -> pd.Series:
        return utc.dt.tz_convert(tz).dt.tz_localize(None).astype("datetime64[us]")

    zoned = s.where(out.isna() & s.str.contains(r"(?:Z|[+-]\d{2}:?\d{2})$", na=False))
    if zoned.notna().any():
        out = out.fillna(to_local(pd.to_datetime(zoned, format="ISO8601", utc=True, errors="coerce")))
    for digits, unit in ((10, "s"), (13, "ms")):
        epoch = s.where(out.isna() & s.str.fullmatch(rf"\d{{{digits}}}", na=False))
        if epoch.notna().any():
            out = out.fillna(to_local(pd.to_datetime(pd.to_numeric(epoch), unit=unit, utc=True, errors="coerce")))
    return out


def _clean(raw: pd.Series) -> pd.Series:
    s = raw.astype("string").str.strip().str.replace(r"\s+", " ", regex=True)
    return s.mask(s.str.lower().isin(["", "null", "none", "nan", "n/a"]))


def _canonical(raw: pd.Series, allowed: list[str], aliases: dict | None = None) -> pd.Series:
    """Case- and separator-insensitive match to a reference list. Unknown values pass through."""
    key = lambda v: v.upper().replace(" ", "_").replace("-", "_")  # noqa: E731
    lookup = {key(a): a for a in allowed} | {key(k): v for k, v in (aliases or {}).items()}
    s = _clean(raw)
    return s.str.upper().str.replace(r"[ -]", "_", regex=True).map(lookup).astype("string").fillna(s)


def standardize(raw: pd.DataFrame, cfg: Config) -> pd.DataFrame:
    ref = cfg["reference"]
    out = pd.DataFrame(index=raw.index)
    out["event_id"] = _clean(raw.event_id).str.upper()
    out["event_timestamp"] = parse_timestamps(raw.event_timestamp, cfg["timezone"])
    out["authentication_type"] = _canonical(raw.authentication_type, ref["auth_types"], ref["auth_type_aliases"])
    out["service_id"] = _canonical(raw.service_id, ref["services"])
    out["region"] = _canonical(raw.region, ref["regions"])
    out["status"] = _canonical(raw.status, [], ref["status_aliases"])
    latency = _clean(raw.response_time_ms).str.replace(r"\s*ms$", "", case=False, regex=True)
    out["response_time_ms"] = pd.to_numeric(latency, errors="coerce").astype("Float64").round()
    out["failure_reason"] = _canonical(raw.failure_reason, ref["failure_reasons"])
    # A failure without a stated reason is still a real failure, so it is kept.
    out.loc[(out.status == "FAILURE").fillna(False) & out.failure_reason.isna(), "failure_reason"] = "Other"
    out["source_system"] = _canonical(raw.source_system, ref["source_systems"])
    return out
