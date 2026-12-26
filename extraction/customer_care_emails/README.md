# customer_care_emails — Pipeline Documentation & Runbook

Part of **DHAP-34: Build Data Pipeline — Local CSV → PostgreSQL via Dockerized
Airflow**. This document covers the `customer_care_emails` dataset
specifically. For spinning up the shared Airflow environment, see
[`../../yourname-project1/README.md`](../../yourname-project1/README.md).

---

## 1. Overview

| | |
|---|---|
| **Purpose** | Customer support email records (Aetheros product suite) used for support-ops analytics: response quality, agent performance, criticality mix, customer satisfaction. |
| **Source CSVs** | `sample_data/customer_care_emails.csv` (2,259 rows) |
| **Target PG table** | `public.customer_care_emails` (external PostgreSQL — see DDL in `config/create_table.sql`) |
| **Manifest** | [`MANIFEST.md`](./MANIFEST.md) |
| **Schema contract** | [`config/schema_expected.yaml`](./config/schema_expected.yaml) |
| **DAG** | [`dags/customer_care_emails_ingest.py`](./dags/customer_care_emails_ingest.py) |

## 2. Environment variables (`.env.sample` reference)

Copy [`.env.sample`](./.env.sample) to `.env` in this folder and fill in real
values. Never commit the real `.env`.

| Variable | Purpose |
|---|---|
| `PG_HOST` / `PG_PORT` / `PG_DB` / `PG_USER` / `PG_PASSWORD` | External PostgreSQL target connection |
| `PG_SCHEMA`, `PG_TABLE` | Target schema/table (`public.customer_care_emails`) |
| `PG_SSLMODE` | SSL mode for the PG connection |
| `DATASET_NAME`, `CSV_PATH`, `SCHEMA_YAML_PATH` | Dataset-specific paths used by the DAG |
| `STATUS_COLUMN` / `STATUS_DONE_VALUE` | Which column + value marks a row as already-processed (`email_status` = `completed`) |

These same variable names are consumed by `docker-compose.yml` (via the
top-level `.env`) so the DAG's environment inside the Airflow containers stays
in sync with what you configure here.

## 3. How to run the pipeline

```bash
# From repo root
cd airflow-dags/yourname-project1
cp .env.example .env
cp ../extraction/customer_care_emails/.env.sample ../extraction/customer_care_emails/.env

docker compose up -d
docker compose logs -f airflow-init      # wait for "Admin user ... created" / migrate done

# Open http://localhost:8080 (airflow / airflow), unpause "customer_care_emails_ingest",
# then trigger it — or trigger from the CLI:
docker compose exec airflow-webserver airflow dags trigger customer_care_emails_ingest

# Follow a run:
docker compose exec airflow-webserver airflow dags list-runs -d customer_care_emails_ingest
docker compose exec airflow-webserver airflow tasks states-for-dag-run \
  customer_care_emails_ingest <run_id>
```

Verify the load directly against the dev target DB:

```bash
psql -h localhost -p 5433 -U target_user -d analytics \
  -c "SELECT email_status, count(*) FROM public.customer_care_emails GROUP BY 1;"
```

## 4. DAG overview

```
file_check  →  validate_schema  →  transform  →  load_postgres
```

| Task | What it does |
|---|---|
| `file_check` | Confirms `sample_data/customer_care_emails.csv` exists and is non-empty. Fails fast otherwise. |
| `validate_schema` | Loads `config/schema_expected.yaml`, checks all expected source columns are present, and spot-checks types/allowed values (`email_status`, `email_criticality`, `agent_effectivity`, `agent_efficiency`, `timestamp`, `customer_satisfaction`). Fails the DAG on any mismatch. |
| `transform` | Strips whitespace on all text columns, drops rows with empty/`nan` required fields, normalizes `email_types`/`product_types` from Python-list-literal strings (`"['inquiry']"`) into clean text (`"inquiry"`), parses `timestamp` (mixed formats — with/without microseconds — handled via `format="mixed"`), casts `customer_satisfaction` to numeric(6,4), and renames columns to match the target table. |
| `load_postgres` | Ensures the target table exists (runs `config/create_table.sql`, which is idempotent via `CREATE TABLE IF NOT EXISTS`), then bulk-inserts rows with `ON CONFLICT (thread_id, email_timestamp, sender) DO NOTHING` — this is what makes "done"/already-loaded rows get skipped safely on re-runs. |

**Idempotency / "skip already-done rows":** the dataset's `email_status`
column takes the values `ongoing` / `completed` — `completed` is treated as
the "done" status (`STATUS_DONE_VALUE`). Re-loading the same CSV (or a CSV
that still contains previously-loaded `completed` rows) will not create
duplicates: the unique index on `(thread_id, email_timestamp, sender)` plus
`ON CONFLICT DO NOTHING` guarantees each row is loaded at most once,
regardless of how many times the DAG runs.

## 5. Troubleshooting

| Error | Cause | Fix |
|---|---|---|
| `CSV not found at expected path` (task: `file_check`) | `sample_data/customer_care_emails.csv` missing or `CSV_PATH` misconfigured | Confirm the file is committed under `sample_data/`, and that `CSV_PATH` in `.env` matches the in-container mount (`/opt/airflow/extraction/customer_care_emails/sample_data/customer_care_emails.csv`) |
| `Schema validation FAILED — missing expected column(s)` | Source CSV columns renamed/removed upstream | Compare the CSV header to `config/schema_expected.yaml`; update the YAML (and `create_table.sql`) if the source genuinely changed, otherwise fix the CSV |
| `Schema validation FAILED — column 'X' has values outside [...]` | New/unexpected category value appeared (e.g. a new `email_criticality` level) | Confirm with the data source whether it's a real new value; if so, add it to `allowed_values` in `schema_expected.yaml` and to the matching `CHECK` constraint in `create_table.sql` |
| `psycopg2.OperationalError: could not connect to server` | Wrong/missing PG credentials, or target DB not reachable from the Airflow container | Check `PG_HOST/PG_PORT/PG_USER/PG_PASSWORD` in `.env`; for local dev confirm `postgres-target` service is healthy: `docker compose ps` |
| Rows silently missing after `transform` despite looking valid | Historically caused by mixed timestamp formats (with/without microseconds) — pandas infers one format and coerces the rest to `NaT` | Already fixed in this DAG via `pd.to_datetime(..., format="mixed")`; if it recurs with a new format variant, inspect `df["timestamp"]` dtype/`NaT` count in the `transform` task logs |
| DAG doesn't show up in the UI | Python import error in the DAG file | `docker compose exec airflow-scheduler airflow dags list-import-errors` |

### Resetting DAG runs / reloading data

```bash
# Clear a specific run's task state so it can be re-run
docker compose exec airflow-webserver airflow tasks clear customer_care_emails_ingest -y

# To reload from scratch in dev, wipe just this table (target DB) then re-trigger:
psql -h localhost -p 5433 -U target_user -d analytics \
  -c "TRUNCATE TABLE public.customer_care_emails;"
docker compose exec airflow-webserver airflow dags trigger customer_care_emails_ingest
```

## 6. Runbook — updating the pipeline

### Updating the schema (YAML/DDL) when the dataset evolves

1. Update `config/schema_expected.yaml` first — add/remove/rename the column
   entry, update `allowed_values` / `nullable` / `type` as needed.
2. Mirror the change in `config/create_table.sql` (add the column with
   `ALTER TABLE ... ADD COLUMN ...` for an existing target table, or update
   the `CREATE TABLE` statement for new deployments).
3. Update `SOURCE_TO_TARGET` / `LIST_LITERAL_COLUMNS` in
   `dags/customer_care_emails_ingest.py` if the column needs special
   transform handling.
4. Re-run the validation logic against a CSV sample locally before deploying
   (e.g. `python3 -c "..."` loading the YAML and comparing to `pd.read_csv(...).columns`).
5. Trigger the DAG in dev (`postgres-target`) first, confirm row counts and a
   few sample rows, then point `.env` at the real external PG target.

### Rerunning with a new CSV drop

1. Replace `sample_data/customer_care_emails.csv` with the new drop (same
   filename, or update `CSV_PATH` in `.env`).
2. Trigger the DAG. `file_check` and `validate_schema` will fail fast if the
   new drop doesn't match the contract.
3. Thanks to `ON CONFLICT (thread_id, email_timestamp, sender) DO NOTHING`,
   it's safe to include previously-loaded rows in the new drop — only new
   rows are inserted.

### Checklist before committing a new dataset (using this one as a template)

- [ ] `MANIFEST.md` — dataset name, local CSV path, target table
- [ ] `.env.sample` — placeholders only, **no real secrets**
- [ ] `config/schema_expected.yaml` — matches the CSV header exactly
- [ ] `config/create_table.sql` — `CREATE TABLE IF NOT EXISTS`, matches the YAML
- [ ] `sample_data/` — CSV committed (or a representative sample, if the full file is large)
- [ ] `dags/<dataset_name>_ingest.py` — file_check → validate_schema → transform → load tasks
- [ ] `README.md` — this document, updated for the new dataset
- [ ] End-to-end DAG run verified against the local `postgres-target` dev service
