"""Identiflow dashboard. Reads only the published Parquet files."""
import sys
from pathlib import Path

import duckdb
import pandas as pd
import plotly.express as px
import plotly.graph_objects as go
import streamlit as st

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
from src.config import load_config  # noqa: E402
from src.warehouse import load_queries  # noqa: E402

BLUE, RED, AMBER = "#3E7CB1", "#D1495B", "#E0A030"
AUTH_LABEL = {"OTP": "OTP", "FINGERPRINT": "Fingerprint", "FACE": "Face", "IRIS": "Iris", "DEMOGRAPHIC": "Demographic"}

st.set_page_config(page_title="Identiflow", page_icon="🪪", layout="wide")
cfg, queries = load_config(), load_queries()


@st.cache_resource(show_spinner="Loading data", max_entries=1)
def open_data(folder: str, version: float) -> duckdb.DuckDBPyConnection:
    """In-memory copy of the published files, reloaded whenever the pipeline republishes."""
    root, con = Path(folder), duckdb.connect()
    con.execute("CREATE TABLE events AS SELECT *, date_trunc('hour', event_timestamp) AS event_hour "
                "FROM read_parquet(?, hive_partitioning = false)", [str(root / "silver" / "*" / "*.parquet")])
    for name in ("hourly_metrics", "hourly_failures", "alerts", "pipeline_runs", "pipeline_files"):
        con.execute(f"CREATE TABLE {name} AS SELECT * FROM read_parquet(?)", [str(root / "gold" / f"{name}.parquet")])
    con.execute("CREATE TABLE quarantined AS SELECT * FROM read_parquet(?)", [str(root / "quarantine" / "events.parquet")])
    return con


stamp = cfg.gold / "pipeline_runs.parquet"
if not stamp.exists() or not any(cfg.silver.glob("*/*.parquet")):
    st.title("Identiflow")
    st.info("There is no data yet. Generate events and run the pipeline, then reload this page.")
    st.code("python -m src.generate_events\npython -m src.pipeline")
    st.stop()
db = open_data(str(cfg.data), stamp.stat().st_mtime)


def frame(sql: str, params=()) -> pd.DataFrame:
    return db.cursor().execute(sql, list(params)).df()


# Filters
first, last = db.cursor().execute("SELECT min(event_hour)::DATE, max(event_hour)::DATE FROM hourly_metrics").fetchone()
with st.sidebar:
    st.header("Filters")
    picked = st.date_input("Dates", (first, last), min_value=first, max_value=last)
    start, end = picked if isinstance(picked, tuple) and len(picked) == 2 else (first, last)
    h0, h1 = st.slider("Hours of the day", 0, 24, (0, 24), format="%d:00")
    ref = cfg["reference"]
    chosen = {
        "region": st.multiselect("Regions", ref["regions"], placeholder="All regions"),
        "service_id": st.multiselect("Services", ref["services"], placeholder="All services"),
        "authentication_type": st.multiselect("Authentication methods", ref["auth_types"], placeholder="All methods",
                                              format_func=lambda v: AUTH_LABEL.get(v, v)),
    }
    if st.button("Reload data", width="stretch"):
        st.rerun()

where, args = "event_hour::DATE BETWEEN ? AND ? AND hour(event_hour) >= ? AND hour(event_hour) < ?", [start, end, h0, h1]
for column, values in chosen.items():
    if values:
        where += f" AND {column} IN ({', '.join('?' * len(values))})"
        args += values


def query(name: str, **fmt) -> pd.DataFrame:
    return frame(queries[name].format(where=where, **fmt), args)


def show(fig: go.Figure, key: str, height: int = 320) -> None:
    fig.update_layout(height=height, margin=dict(l=0, r=0, t=10, b=0), legend=dict(orientation="h", y=1.12, title=None),
                      hovermode=fig.layout.hovermode or "closest")
    st.plotly_chart(fig, width="stretch", key=key, config={"displayModeBar": False})


st.title("Identiflow")
st.caption("Authentication service health. All events are synthetic; times are in India Standard Time.")

totals = query("dash_totals").iloc[0]
if not totals.events:
    st.warning("No events match these filters. Widen the dates or clear a filter.")
    st.stop()

cols = st.columns(5)
cols[0].metric("Total events", f"{int(totals.events):,}")
cols[1].metric("Success rate", f"{100 * (1 - totals.failures / totals.events):.1f}%")
cols[2].metric("Failed events", f"{int(totals.failures):,}")
cols[3].metric("Average latency", f"{totals.avg_ms:.0f} ms")
cols[4].metric("95th percentile latency", f"{query('dash_p95').p95_ms[0]:.0f} ms")

# Alerts belong to one service or one region, so each is matched against its own filter.
alerts = frame("SELECT * FROM alerts WHERE event_hour::DATE BETWEEN ? AND ? AND hour(event_hour) >= ? "
               "AND hour(event_hour) < ? ORDER BY event_hour DESC", [start, end, h0, h1])
for dim in ("service_id", "region"):
    if chosen[dim]:
        alerts = alerts[(alerts.dimension != dim) | alerts.dimension_value.isin(chosen[dim])]

overview, latency, quality, runs = st.tabs(["Overview", "Latency", "Data quality", "Pipeline runs"])

with overview:
    st.subheader("Failure rate by service and hour")
    heat = query("dash_service_heatmap")
    heat["failure_pct"] = heat.failure_pct.where(heat.events >= cfg["monitoring"]["min_events"])
    grid = heat.pivot(index="service_id", columns="event_hour", values="failure_pct")
    fig = go.Figure(go.Heatmap(
        z=grid.to_numpy(dtype=float), x=grid.columns, y=grid.index, zmin=0, zmax=30, ygap=3,
        colorscale=[[0, "rgba(62,124,177,0.16)"], [0.25, "rgba(224,160,48,0.75)"], [1, RED]],
        colorbar=dict(title="Failed", ticksuffix="%", thickness=10), hoverongaps=False,
        hovertemplate="%{y}, %{x|%d %b %H:%M}<br>%{z:.1f}% failed<extra></extra>"))
    fig.update_yaxes(autorange="reversed")
    show(fig, "heat", 300)
    st.caption(f"Blank cells had fewer than {cfg['monitoring']['min_events']} events, too few for a meaningful rate.")

    st.subheader("Unusual hours")
    if alerts.empty:
        st.success("No unusual failure or latency trends in this period.")
    else:
        is_rate = alerts.alert_type == "FAILURE_RATE"
        fmt = lambda s: [f"{v:.1%}" if r else f"{v:.0f} ms" for v, r in zip(s, is_rate)]  # noqa: E731
        st.dataframe(pd.DataFrame({
            "Hour": alerts.event_hour.dt.strftime("%d %b %Y %H:%M"),
            "Affected": alerts.dimension_value,
            "Problem": is_rate.map({True: "High failure rate", False: "High median latency"}),
            "Observed": fmt(alerts.observed), "Usual": fmt(alerts.baseline),
            "Severity": alerts.severity.str.capitalize(), "Events": alerts.events,
        }), hide_index=True, width="stretch")
        if chosen["authentication_type"]:
            st.caption("Alerts cover all authentication methods.")

    st.subheader("Authentication volume")
    vol = query("dash_volume").melt("event_hour", var_name="Outcome", value_name="Events")
    fig = px.bar(vol, x="event_hour", y="Events", color="Outcome", color_discrete_map={"Successful": BLUE, "Failed": RED},
                 labels={"event_hour": ""})
    fig.update_layout(bargap=0.1, hovermode="x unified")
    show(fig, "volume")

    left, right = st.columns(2)
    with left:
        st.subheader("Average traffic by hour of day")
        show(px.bar(query("dash_hour_profile"), x="hour", y="events", color_discrete_sequence=[BLUE],
                    labels={"hour": "Hour", "events": "Events per day"}), "profile")
    with right:
        st.subheader("Failure reasons")
        reasons = query("dash_reasons")
        if reasons.empty:
            st.info("No failures in this selection.")
        else:
            show(px.bar(reasons, x="failures", y="failure_reason", orientation="h", text_auto=True,
                        color_discrete_sequence=[RED], labels={"failures": "Failed events", "failure_reason": ""}), "reasons")

    left, right = st.columns(2)
    with left:
        st.subheader("Volume by region")
        show(px.bar(query("dash_breakdown", column="region"), x="events", y="slice", orientation="h", text_auto=",",
                    color_discrete_sequence=[BLUE], labels={"events": "Events", "slice": ""}), "regions", 400)
    with right:
        st.subheader("Authentication methods")
        auth = query("dash_breakdown", column="authentication_type").sort_values("events", ascending=False)
        st.dataframe(auth.assign(slice=auth.slice.map(AUTH_LABEL)), hide_index=True, width="stretch", column_config={
            "slice": "Method", "events": st.column_config.NumberColumn("Events", format="localized"),
            "failure_pct": st.column_config.NumberColumn("Failed", format="%.1f%%"),
            "avg_ms": st.column_config.NumberColumn("Average", format="%.0f ms"),
            "p95_ms": st.column_config.NumberColumn("95th percentile", format="%.0f ms")})

with latency:
    st.subheader("Response time")
    lat = query("dash_latency").melt("event_hour", var_name="Measure", value_name="ms")
    fig = px.line(lat, x="event_hour", y="ms", color="Measure", labels={"event_hour": "", "ms": "Milliseconds"},
                  color_discrete_map={"Average": BLUE, "95th percentile": AMBER})
    fig.update_layout(hovermode="x unified")
    show(fig, "latency", 360)
    st.caption("Overnight hours have few events, so one or two timeouts can lift the 95th percentile sharply.")
    left, right = st.columns(2)
    for place, column, title in ((left, "authentication_type", "By authentication method"), (right, "service_id", "By service")):
        with place:
            st.subheader(title)
            by = query("dash_breakdown", column=column).sort_values("slice")
            if column == "authentication_type":
                by["slice"] = by.slice.map(AUTH_LABEL)
            by = by.rename(columns={"avg_ms": "Average", "p95_ms": "95th percentile"})
            show(px.bar(by.melt("slice", ["Average", "95th percentile"], "Measure", "ms"), x="slice", y="ms",
                        color="Measure", barmode="group", labels={"slice": "", "ms": "Milliseconds"},
                        color_discrete_map={"Average": BLUE, "95th percentile": AMBER}), f"lat_{column}")

with quality:
    st.caption("These figures cover every file received. The sidebar filters do not apply here.")
    q = frame("SELECT sum(rows_read) AS read, sum(inserted) AS ok, sum(duplicates) AS dup, sum(quarantined) AS bad, "
              "sum(late) AS late, count(*) FILTER (status = 'REJECTED') AS rejected FROM pipeline_files").iloc[0]
    cols = st.columns(5)
    cols[0].metric("Rows received", f"{int(q.read):,}")
    cols[1].metric("Accepted", f"{100 * q.ok / max(q.read, 1):.2f}%")
    cols[2].metric("Duplicates dropped", f"{int(q['dup']):,}")
    cols[3].metric("Quarantined", f"{int(q.bad):,}")
    cols[4].metric("Accepted but late", f"{int(q.late):,}")

    left, right = st.columns(2)
    with left:
        st.subheader("Why records were quarantined")
        why = frame("SELECT reason, count(*) AS records FROM (SELECT unnest(string_split(reasons, ';')) AS reason "
                    "FROM quarantined) GROUP BY 1 ORDER BY 2")
        why["reason"] = why.reason.str.replace("_", " ").str.capitalize()
        if why.empty:
            st.info("Nothing has been quarantined.")
        else:
            fig = px.bar(why, x="records", y="reason", orientation="h", text_auto=True, color_discrete_sequence=[AMBER],
                         labels={"records": "Records", "reason": ""})
            fig.update_traces(textangle=0, textposition="outside", cliponaxis=False)
            show(fig, "why", 440)
    with right:
        st.subheader("Quarantined by source system")
        src = frame("SELECT regexp_extract(source_file, '(Service_[A-Z])', 1) AS source, sum(quarantined) AS quarantined, "
                    "sum(rows_read) AS received, 100.0 * sum(quarantined) / sum(rows_read) AS pct "
                    "FROM pipeline_files WHERE rows_read > 0 GROUP BY 1 ORDER BY 1")
        src["source"] = src.source.replace("", "Unrecognized file name")
        st.dataframe(src, hide_index=True, width="stretch", column_config={
            "source": "Source", "quarantined": "Quarantined", "received": "Received",
            "pct": st.column_config.NumberColumn("Share", format="%.2f%%")})
    if q.rejected:
        st.subheader("Rejected files")
        st.dataframe(frame("SELECT source_file AS \"File\", error AS \"Reason\", processed_at AS \"Processed\" "
                           "FROM pipeline_files WHERE status = 'REJECTED' ORDER BY processed_at DESC"),
                     hide_index=True, width="stretch")
    st.subheader("Quarantined records")
    st.dataframe(frame("SELECT source_file AS \"File\", row_number AS \"Row\", reasons AS \"Reasons\", raw_record AS \"Original record\" "
                       "FROM quarantined ORDER BY rejected_at DESC, source_file, row_number LIMIT 500"),
                 hide_index=True, width="stretch")
    st.caption("Showing up to 500 records. The full set is in data/quarantine/events.parquet.")

with runs:
    st.subheader("Run history")
    st.dataframe(frame("""
        SELECT started_at AS "Started", status AS "Status", date_diff('millisecond', started_at, finished_at) / 1000.0 AS "Seconds",
               files_processed AS "Files", files_skipped AS "Already processed", files_rejected AS "Rejected",
               rows_read AS "Rows", inserted AS "Inserted", duplicates AS "Duplicates", quarantined AS "Quarantined",
               hours_refreshed AS "Hours refreshed", alerts AS "Alerts", error AS "Error"
        FROM pipeline_runs ORDER BY started_at DESC"""), hide_index=True, width="stretch",
        column_config={"Seconds": st.column_config.NumberColumn(format="%.1f")})
    st.subheader("Files")
    st.dataframe(frame("""
        SELECT processed_at AS "Processed", source_file AS "File", status AS "Status", rows_read AS "Rows", inserted AS "Inserted",
               duplicates AS "Duplicates", quarantined AS "Quarantined", late AS "Late", run_id AS "Run"
        FROM pipeline_files ORDER BY processed_at DESC"""), hide_index=True, width="stretch")
