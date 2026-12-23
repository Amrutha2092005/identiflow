"""Detects hours in which a service or region behaves unlike its own recent past.

Failure rate: exact one-sided binomial test against the slice's trailing failure rate.
A plain z-score is unreliable here because quiet hours contain very few failures.

Latency: robust z-score (median and MAD, scaled by hourly volume) on the hourly median,
which a handful of timeouts cannot move.

Hours that raise an alert are left out of later baselines, so a long incident does not
teach the detector that failure is normal.
"""
import math

import numpy as np
import pandas as pd

from src.config import Config


def binomial_tail(k: int, n: int, p: float) -> float:
    """P(X >= k) for X ~ Binomial(n, p)."""
    if k <= 0:
        return 1.0
    if p <= 0:
        return 0.0
    if p >= 1:
        return 1.0
    log_fact = math.lgamma(n + 1)
    return min(1.0, math.fsum(
        math.exp(log_fact - math.lgamma(i + 1) - math.lgamma(n - i + 1) + i * math.log(p) + (n - i) * math.log1p(-p))
        for i in range(k, n + 1)))


def _scan(hours: np.ndarray, events, failures, p50, m: dict) -> list[tuple]:
    alerts, lookback = [], np.timedelta64(m["lookback_hours"], "h")
    ok_fail = np.ones(len(hours), dtype=bool)
    ok_lat = np.ones(len(hours), dtype=bool)
    for i in range(len(hours)):
        n, k = int(events[i]), int(failures[i])
        if n < m["min_events"]:
            continue
        recent = np.zeros(len(hours), dtype=bool)
        recent[:i] = hours[:i] >= hours[i] - lookback

        base = recent & ok_fail
        if base.sum() >= m["min_baseline_hours"]:
            rate = (failures[base].sum() + 1) / (events[base].sum() + 2)
            if k >= m["failure_min_count"] and k / n >= m["failure_min_ratio"] * rate:
                p = binomial_tail(k, n, rate)
                if p < m["failure_p_value"]:
                    ok_fail[i] = False
                    alerts.append((hours[i], "FAILURE_RATE", k / n, rate, -math.log10(max(p, 1e-300)), n))

        base = recent & ok_lat & (events >= m["min_events"])
        if base.sum() >= m["min_baseline_hours"]:
            mid = float(np.median(p50[base]))
            # A median of n values has noise proportional to 1/sqrt(n), so quiet hours get more slack.
            unit = 1.4826 * float(np.median(np.abs(p50[base] - mid) * np.sqrt(events[base])))
            spread = max(unit / math.sqrt(n), 0.02 * mid, 1.0)
            z = (p50[i] - mid) / spread
            if z >= m["latency_robust_z"] and p50[i] >= m["latency_min_ratio"] * mid:
                ok_lat[i] = False
                alerts.append((hours[i], "LATENCY", float(p50[i]), mid, float(z), n))
    return alerts


def detect(con, cfg: Config) -> int:
    """Rebuild gold.alerts from gold.hourly_health. Must run inside the caller's transaction."""
    m = cfg["monitoring"]
    health = con.execute("""
        SELECT dimension, dimension_value, event_hour, events, failures, p50_ms
        FROM gold.hourly_health WHERE list_contains(?, dimension) ORDER BY ALL
    """, [m["dimensions"]]).df()
    rows = []
    for (dim, value), g in health.groupby(["dimension", "dimension_value"]):
        found = _scan(g.event_hour.to_numpy(), g.events.to_numpy(), g.failures.to_numpy(), g.p50_ms.to_numpy(), m)
        for hour, kind, observed, baseline, score, n in found:
            severity = "CRITICAL" if observed >= (5 if kind == "FAILURE_RATE" else 2.5) * baseline else "WARNING"
            rows.append((pd.Timestamp(hour).to_pydatetime(), dim, value, kind, observed, baseline, score, n, severity))
    con.execute("DELETE FROM gold.alerts")
    if rows:
        con.executemany("INSERT INTO gold.alerts VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)", rows)
    return len(rows)
