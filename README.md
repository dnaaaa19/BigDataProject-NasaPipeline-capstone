# pipeline_apod — NASA Astronomy Picture of the Day

A single-container Dagster pipeline that ingests NASA's daily Astronomy
Picture of the Day (APOD) and appends it to a running history table in a
Postgres warehouse.

Originally built as the Track A capstone entry for the
[dagster-workshop-multi](https://github.com/<original-org>/dagster-workshop-multi)
course, and separated out here as its own standalone, runnable project.

Unlike a simple "fetch and replace" pipeline, APOD's source data is
genuinely append-only by nature — one new entry per day — so this project
exercises a different write pattern (`if_exists="append"`) and a different
kind of data-quality check (payload completeness) than a typical
truncate-and-load ingestion pipeline.

## What it does

- **`raw_apod`** — fetches today's Astronomy Picture of the Day entry
  (title, explanation, media type, image/video URL, date) from the
  [NASA APOD API](https://api.nasa.gov/).
- **`apod_history_table`** — appends that entry onto the running
  `apod_history` table in the warehouse, so the table grows by one row per
  run instead of being replaced.
- **`raw_apod_completeness_check`** — an `@asset_check` on `raw_apod` that
  fails if the day's entry is missing a title, explanation, or media URL,
  or has an unrecognized `media_type` — catching a malformed or partial
  NASA response before it reaches the warehouse.
- **`refresh_apod_daily`** — a schedule that runs the pipeline once a day.

<img width="940" height="179" alt="image" src="https://github.com/user-attachments/assets/4fbf17d6-1d63-4b16-8456-1d33e2b57665" />

```
raw_apod  ---->  apod_history_table
   |
   v
raw_apod_completeness_check
(@asset_check, blocks malformed
 NASA responses from landing)
```

## Architecture

```
                dagster_webserver (:3000)  <-- workspace.yaml -->  dagster_daemon
                         |                                              |
                         +---------------------+-----------------------+
                                                |
                        dagster_postgresql  (Dagster's own run/schedule/event storage)

                         pipeline_apod (:4000)
                         api.nasa.gov  ->  raw_apod
                                 |
                                 v
                         warehouse_postgresql  (apod_history table)
```

`pipeline_apod` is an independent code location — its own `Dockerfile`,
`requirements.txt`, and `db.py`/`source.py`/`main.py` — that only talks to
`warehouse_postgresql` as its landing zone, and to `dagster_postgresql`
(indirectly, through the webserver/daemon) for Dagster's own run history.

## Running it

### With Docker

```bash
docker compose up --build
```

Open http://localhost:3000, find `pipeline_apod` under **Deployment >
Code Locations**, and materialize its assets (or wait for the daily
schedule).

By default it uses NASA's public `DEMO_KEY`, which is rate-limited (30
requests/hour, 50/day per IP). To raise that limit, get a free personal
key at https://api.nasa.gov and set it as `NASA_API_KEY` for the
`pipeline_apod` service in `docker-compose.yml`.

### Locally, without Docker

`pipeline_apod`'s `db.py` falls back to a local SQLite file whenever the
`WAREHOUSE_*` environment variables aren't set, so it needs zero external
services to run:

```bash
cd pipeline_apod
pip install -r requirements.txt
dagster dev -f main.py
```

This starts a local Dagster UI where you can materialize the assets
directly against a `warehouse.db` SQLite file created in the current
directory.

To run the whole workspace (webserver + this one pipeline) exactly as it
would appear under Docker Compose, but without any containers:

```bash
pip install -r requirements-dev.txt
dagster dev -w workspace.local.yaml
```

### Running the tests

Fully local and fully mocked — no network access or database required:

```bash
cd pipeline_apod
pip install -r requirements.txt
pytest
```
<img width="940" height="157" alt="image" src="https://github.com/user-attachments/assets/f98196d0-64de-450e-b374-40f884c2e5df" />


## Project layout

```
nasa-apod-pipeline/
├── docker-compose.yml       # dagster_postgresql, warehouse_postgresql, pipeline_apod, webserver, daemon
├── Dockerfile                # image for dagster_webserver / dagster_daemon
├── dagster.yaml               # Dagster instance config (Postgres-backed run/event storage)
├── workspace.yaml              # code locations for Docker Compose (grpc_server)
├── workspace.local.yaml         # code locations for local `dagster dev` (python_file)
├── requirements.txt              # webserver/daemon dependencies
├── requirements-dev.txt           # combined deps for local no-Docker dev
└── pipeline_apod/
    ├── Dockerfile             # image for the pipeline_apod grpc code server
    ├── requirements.txt        # this pipeline's own dependencies
    ├── source.py                 # NASA APOD API client
    ├── db.py                      # warehouse read/write (Postgres, with local SQLite fallback)
    ├── main.py                     # Dagster asset/asset-check/schedule definitions
    └── tests/                       # unit tests (fully mocked, no network/DB needed)
```

## Data source

[NASA APOD API](https://api.nasa.gov/) — public, free, no signup required
to use the shared `DEMO_KEY`. One row per day: date, title, explanation,
media type (`image` or `video`), and the media URL (plus an HD URL for
images).

## Quality gate

`raw_apod_completeness_check` fails the run if the day's entry is missing
a title, an explanation, or a media URL, or reports a `media_type` outside
`{"image", "video"}` — a cheap but meaningful guard against a partial or
malformed API response silently landing in the warehouse.

## What I'd do differently in production

The SQLite fallback is a local-dev convenience only — production would
always point at the real warehouse, with connection secrets coming from a
secrets manager rather than plain environment variables. There's also no
retry/backoff around the NASA API call, no dedup logic if the job is
accidentally run twice for the same date (append would just double the
row), and no partitioning by date — a real version of this would key the
table on `apod_date`, upsert instead of blind-append, and probably use a
Dagster partition per day so backfills for a specific date range are a
first-class operation instead of an ad-hoc re-run.
