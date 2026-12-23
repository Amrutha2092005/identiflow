"""Refreshes gold for the hours that changed, leaving all other hours alone."""
from src.warehouse import load_queries

TABLES = ["hourly_metrics", "hourly_failures", "hourly_health"]


def refresh_gold(con) -> int:
    """Delete and rebuild stale hours. Must run inside the caller's transaction."""
    queries = load_queries()
    for table in TABLES:
        con.execute(f"DELETE FROM gold.{table} WHERE event_hour IN (SELECT event_hour FROM meta.dirty_hours)")
        con.execute(queries[f"gold_{table}"])
    return con.execute("SELECT count(*) FROM meta.dirty_hours").fetchone()[0]
