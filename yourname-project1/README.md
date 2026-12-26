# Airflow Docker Environment — DHAP-34

Reproducible, containerized Apache Airflow (LocalExecutor) environment that
orchestrates the `customer_care_emails` ingestion pipeline: local CSV ->
schema validation -> transform -> load into PostgreSQL.

## Prerequisites

- Docker + Docker Compose v2 (`docker compose version`)
- ~4 GB RAM free for Docker
- Port `8080` (Airflow UI) and `5433` (dev target Postgres) free on the host

## Setup

```bash
cd airflow-dags/yourname-project1

# 1. Create your local env file from the template
cp .env.example .env
# edit .env if needed (defaults work out of the box for local dev/testing)

# 2. Also create the per-dataset env file used by the DAG
cp ../extraction/customer_care_emails/.env.sample ../extraction/customer_care_emails/.env

# 3. Start everything (metadata DB, dev target DB, webserver, scheduler)
docker compose up -d

# 4. Watch initialization finish (airflow-init runs migrate + creates the admin user)
docker compose logs -f airflow-init
```

## Usage

- **Airflow UI:** http://localhost:8080 — login `airflow` / `airflow`
  (or whatever you set in `.env`).
- **DAG:** `customer_care_emails_ingest` — unpause it in the UI or trigger via CLI:
  ```bash
  docker compose exec airflow-webserver airflow dags trigger customer_care_emails_ingest
  ```
- **Dev target Postgres** (simulates the external PG target) is reachable from
  the host at `localhost:5433` with the credentials in `.env`:
  ```bash
  psql -h localhost -p 5433 -U target_user -d analytics
  ```

## Shutting down

```bash
docker compose down          # stop containers, keep data
docker compose down -v       # stop containers AND wipe DB volumes (clean slate)
```

## Project layout

```
airflow-dags/
  yourname-project1/
    docker-compose.yml     # Airflow (webserver/scheduler) + metadata Postgres + dev target Postgres
    .env.example           # template for Airflow/PG vars
    requirements.txt       # Python deps installed into the Airflow image
    dags/                  # DAGs are actually mounted from ../extraction/*/dags (see compose volumes)
    README.md              # this file
  extraction/
    customer_care_emails/  # dataset scaffold — see its own README.md for the runbook
```

> Note: `docker-compose.yml` mounts `../extraction` into every Airflow
> container at `/opt/airflow/extraction`, and Airflow's `dags_folder` picks up
> `extraction/customer_care_emails/dags/customer_care_emails_ingest.py`
> automatically — no need to duplicate DAG files into this folder's `dags/`.

## Troubleshooting

| Symptom | Fix |
|---|---|
| `airflow-init` exits non-zero | `docker compose logs airflow-init` — usually a Postgres-not-ready race; rerun `docker compose up -d` |
| `airflow: command not found` inside `airflow-init`/`airflow-webserver`/`airflow-scheduler` logs | A `pip install -r requirements.txt` without `--constraint` resolved a provider package that pulled in a different Airflow major version and overwrote the base image's Airflow install. Fixed by using `_PIP_ADDITIONAL_REQUIREMENTS` (see `docker-compose.yml`) instead of a custom pip install command — do not reintroduce a bare `pip install -r requirements.txt` in the service commands |
| UI shows "The scheduler does not appear to be running" | `docker compose restart airflow-scheduler` |
| Port `8080` already in use | Change the left-hand port in `docker-compose.yml`'s `airflow-webserver.ports` |
| DAG not appearing in UI | Confirm the file is under `extraction/customer_care_emails/dags/` and has no Python syntax errors: `docker compose exec airflow-scheduler airflow dags list-import-errors` |
