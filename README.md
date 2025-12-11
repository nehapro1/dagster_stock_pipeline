# Dockerized Dagster Stock Pipeline

This project is a Dockerized data pipeline implemented with **Dagster** that periodically fetches stock data from Alpha Vantage (free API) and writes parsed results into a **PostgreSQL** table.

## What you get in this zip
- `docker-compose.yml` — starts Postgres, `dagit` (Dagster UI), and `dagster-daemon` for scheduled runs.
- `pipeline/` — the Dagster repository and job code.
- `.env.example` — example environment variables to copy into `.env`.
- `init_db.sql` — DDL to create the target table.
- `README.md` — this file.

## Quick start (tested locally)

1. Copy the example env:
```bash
cp .env.example .env
# Edit .env and set ALPHA_VANTAGE_API_KEY and DATABASE_URL as described.
```

2. Create the Postgres table (one-time):
```bash
docker-compose up -d postgres
# Wait a few seconds for Postgres to be ready, then run:
docker exec -it $(docker ps --filter "ancestor=postgres:15" -q) psql -U ${POSTGRES_USER:-postgres} -d ${POSTGRES_DB:-stocks} -f /var/lib/postgresql/init_db.sql
# Alternatively run the included init_db.sql from your host psql client.
```

> **Note:** The `init_db.sql` is also mounted into the Postgres container at `/var/lib/postgresql/init_db.sql` for convenience.

3. Start the entire stack:
```bash
docker-compose up -d
```

4. Open Dagit UI: http://localhost:3000 — you'll see the repository and the scheduled job.
   - The job is scheduled hourly by default; the `dagster-daemon` service must be running for schedules to execute.

## Files of interest
- `pipeline/repository.py` — Dagster repository, exposes the job and the schedule.
- `pipeline/jobs/fetch_stock_job.py` — The Dagster job that fetches and stores stock data.
- `pipeline/ops/fetch_and_store.py` — Core logic: calls Alpha Vantage API, parses JSON, and upserts into Postgres.
- `pipeline/utils/db.py` — Helper to open connections to Postgres using `psycopg2` and environment variable `DATABASE_URL`.
- `.env.example` — shows required env vars like `ALPHA_VANTAGE_API_KEY` and `DATABASE_URL`.

## Environment variables (use `.env` file)
- `ALPHA_VANTAGE_API_KEY` — your Alpha Vantage API key (free, https://www.alphavantage.co).
- `POSTGRES_USER`, `POSTGRES_PASSWORD`, `POSTGRES_DB` — optional Postgres overrides.
- `DATABASE_URL` — a SQLAlchemy-style or libpq URL, e.g.
  `postgresql+psycopg2://postgres:postgres@postgres:5432/stocks`

## Security & best practices
- Secrets are read from environment variables. Do **not** commit your real `.env` to source control.
- For production, use a secrets manager and lock down network access to Postgres.

## Notes & limitations
- This project uses the free Alpha Vantage API which has rate limits (5 requests/minute, 500/day for free tier). The job handles missing fields and temporary API failures with retry logic.
- Dagster's schedule execution relies on `dagster-daemon` — keep it running to ensure scheduled runs.

If you want the same pipeline implemented using **Airflow** instead of Dagster, ask and I'll produce an Airflow-based docker-compose + DAG variant.
