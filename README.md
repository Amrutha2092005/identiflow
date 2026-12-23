# Identiflow

A data engineering platform that ingests raw authentication events, cleans and validates them,
and shows how healthy each service is. It processes 100,000 synthetic events through a
bronze, silver and gold pipeline and flags hours with unusual failures or latency.

![Dashboard](docs/dashboard.png)

> All data is synthetic. The project contains no Aadhaar numbers, biometrics or personal data,
> and is not affiliated with or endorsed by UIDAI.

## Quick start

Needs Python 3.11 or newer.

```bash
python -m venv .venv
source .venv/bin/activate          # Windows: .venv\Scripts\activate
pip install -r requirements.txt

python -m src.generate_events      # write 7 days of raw files to data/landing
python -m src.pipeline             # process them
streamlit run dashboard/app.py     # open http://localhost:8501
```

Or with Docker: `docker compose up --build`

### See incremental loading

```bash
python -m src.generate_events --append   # the next 6 hours of files arrive
python -m src.pipeline                   # only the 4 new files are processed
```

| Command | What it does |
|---|---|
| `python -m src.pipeline` | Process new files once |
| `python -m src.pipeline watch --interval 30` | Keep checking for new files |
| `python -m src.pipeline rebuild` | Rebuild silver and gold from bronze |
| `python -m src.pipeline reset` | Delete all generated data |

## Architecture

```mermaid
flowchart LR
    G[Event generator] -->|CSV and JSON| L[Landing]
    L --> I[Ingestion] --> B[(Bronze<br>raw text)]
    B --> V[Standardize<br>and validate]
    V -->|valid| S[(Silver<br>clean, deduplicated)]
    V -->|invalid| Q[(Quarantine<br>with reasons)]
    S --> A[(Gold<br>hourly metrics)] --> M[Monitoring] --> D[Dashboard]
    S --> D
    Q --> D
```

| Layer | Contents |
|---|---|
| Bronze | Every row exactly as received, as text, with its file, row number and arrival time. Never modified. |
| Silver | One typed, standardized row per event, partitioned by date. |
| Gold | Hourly metrics, failure reasons, service health and alerts. |
| Quarantine | Rejected rows with every rule they broke and the original record. |

DuckDB is the working database. After each run the results are published as Parquet, which is all the
dashboard reads, so it never blocks the pipeline.

## How it works

**Incremental.** Files are identified by a hash of their content, so a file is processed once even if it is
renamed or sent again. Only the hours touched by new events are recalculated in gold.

**Idempotent and crash-safe.** Each file's rows and its manifest entry are committed in one transaction. Hours that need
refreshing are recorded in that same transaction and cleared only after publishing, so the next
run finishes whatever a crash interrupted.

**Nothing disappears.** For every file, rows read must equal rows inserted, duplicated and quarantined,
or the load is rolled back.

**Duplicates and conflicts are different.** A repeated event with the same content is dropped. The same
`event_id` with different content is quarantined, because it points to a fault in the source.

**Time zones.** Sources send local time, day-first dates and UTC. All are stored as India Standard Time.

**Monitoring.** Each service and region is compared with its own previous 72 hours. Failure rates use an exact
binomial test, and latency uses a robust z-score on the hourly median. Both account for quiet hours having few events.

## Results

Measured on the default configuration (100,000 events, seed 42).

| Measure | Result |
|---|---|
| Rows received, including injected duplicates and malformed lines | about 101,000 |
| Valid events loaded | 98,961, exactly the number the generator produced |
| Success rate | 97.2% |
| Average latency | 191 ms |

The generator plants three incidents lasting seven hours in total. Across 12 random seeds at 100,000 events, the
detector found all 84 incident hours and raised no alert outside them. It also raised 15 extra alerts during those hours,
because a failing service raises the failure rate of the regions it serves, and the reverse. These incidents are large; subtler
ones would be harder to detect.

## Tests

```bash
pip install -r requirements-dev.txt
pytest
```

The end-to-end test compares the pipeline's output with the generator's record of what it injected. Others cover
validation rules, duplicates, late events, crash recovery, rebuilds and the dashboard. GitHub Actions runs them, and builds
the Docker image, on every push.

## Project layout

```
config/config.yaml        settings: volumes, defect rates, rules, alert thresholds
src/generate_events.py    synthetic events
src/ingestion.py          file discovery and bronze
src/transformation.py     standardization
src/validation.py         row-level rules
src/warehouse.py          DuckDB loading, deduplication and publishing
src/aggregation.py        gold refresh
src/monitoring.py         anomaly detection
src/pipeline.py           commands and orchestration
sql/                      table definitions and analytical queries
dashboard/app.py          Streamlit dashboard
tests/                    automated tests
```

## Limits

- One pipeline process at a time, because DuckDB allows a single writer.
- Files must be complete when they appear in `data/landing`. Write to a `.tmp` name and rename.
- Loading is in micro-batches of files. Kafka and Airflow are not included; a Kafka consumer could write
  files to `data/landing`, and Airflow could call `python -m src.pipeline`.
