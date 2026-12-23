"""Row-level rules. Every broken rule is reported, not only the first."""
import pandas as pd

from src.config import COLUMNS, Config
from src.transformation import _clean


def validate(raw: pd.DataFrame, std: pd.DataFrame, cfg: Config) -> pd.Series:
    """Semicolon-separated reason codes per row; an empty string means valid."""
    rules, ref = cfg["validation"], cfg["reference"]
    malformed = raw["_malformed"].notna()
    checks: dict[str, pd.Series] = {}

    missing = {c: _clean(raw[c]).isna() for c in COLUMNS if c != "failure_reason"}
    for col, mask in missing.items():
        checks[f"MISSING_{col.upper()}"] = mask

    checks["INVALID_EVENT_ID"] = ~missing["event_id"] & ~std.event_id.str.fullmatch(r"EVT\d+", na=False)
    ts = std.event_timestamp
    checks["INVALID_EVENT_TIMESTAMP"] = ~missing["event_timestamp"] & ts.isna()
    checks["FUTURE_EVENT_TIMESTAMP"] = ts > raw["_received_at"] + pd.Timedelta(minutes=rules["max_future_minutes"])
    checks["STALE_EVENT_TIMESTAMP"] = ts < pd.Timestamp(rules["earliest_timestamp"])

    ms = std.response_time_ms
    in_range = ms.between(0, rules["max_response_time_ms"]).fillna(False).astype(bool)
    checks["INVALID_RESPONSE_TIME_MS"] = ~missing["response_time_ms"] & ~in_range

    allowed = {
        "authentication_type": ref["auth_types"], "service_id": ref["services"], "region": ref["regions"],
        "status": ["SUCCESS", "FAILURE"], "source_system": ref["source_systems"],
    }
    for col, values in allowed.items():
        checks[f"UNKNOWN_{col.upper()}"] = ~missing[col] & ~std[col].isin(values)
    reason = std.failure_reason
    checks["UNKNOWN_FAILURE_REASON"] = reason.notna() & ~reason.isin(ref["failure_reasons"])
    checks["SUCCESS_WITH_FAILURE_REASON"] = (std.status == "SUCCESS").fillna(False) & reason.notna()

    result = pd.Series("", index=raw.index, dtype=object)
    for code, mask in checks.items():
        mask = mask.fillna(False).astype(bool) & ~malformed
        result[mask] = result[mask] + code + ";"
    result[malformed] = "MALFORMED_RECORD"
    return result.str.rstrip(";")
