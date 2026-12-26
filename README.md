# Customer Care Emails ETL Pipeline (Apache Airflow + PostgreSQL)

A containerized, end-to-end ETL data pipeline built with **Apache Airflow** (`LocalExecutor`), **Docker Compose**, and **PostgreSQL** for scalable, idempotent ingestion of customer support email records (`customer_care_emails`, 2,259 rows).

> **Epic:** DHAP-34 — Local CSV → PostgreSQL via Dockerized Airflow

## Architecture & DAG Flow

```text
sample_data/customer_care_emails.csv
                │
                ▼
         [ file_check ]         Verifies source CSV exists and is non-empty
                │
                ▼
       [ validate_schema ]      Checks columns, types & allowed values against config/schema_expected.yaml
                │
                ▼
          [ transform ]         Cleans whitespace, parses mixed timestamps, normalizes list strings, casts types
                │
                ▼
        [ load_postgres ]       Ensures table exists (create_table.sql) & bulk-loads idempotently into PostgreSQL
```

- **Target table:** `public.customer_care_emails`
- **Idempotency:** Uses a unique index on `(thread_id, email_timestamp, sender)` with `ON CONFLICT DO NOTHING` so re-runs safely skip already-loaded rows (`email_status = 'completed'`).

## Repository Structure

```text
customer_care_emails_pipeline/
├── yourname-project1/
│   ├── docker-compose.yml              # Airflow (webserver/scheduler) + metadata Postgres + dev target Postgres
│   ├── .env.example                    # Environment template for Airflow and PostgreSQL
│   ├── requirements.txt                # Python dependencies
│   ├── dags/                           # Mounted alongside ../extraction/*/dags
│   └── README.md                       # Docker environment setup guide
└── extraction/
    └── customer_care_emails/
        ├── dags/
        │   └── customer_care_emails_ingest.py   # Airflow DAG definition
        ├── config/
        │   ├── schema_expected.yaml             # Schema & value validation contract
        │   └── create_table.sql                 # Idempotent PostgreSQL DDL
        ├── sample_data/
        │   └── customer_care_emails.csv         # Sample dataset (2,259 rows)
        ├── .env.sample                          # Per-dataset environment template
        ├── MANIFEST.md                          # Dataset metadata & column description
        ├── logs/
        └── README.md                            # Pipeline documentation & runbook
```

## Prerequisites

- Docker & Docker Compose v2 (`docker compose version`)
- ~4 GB free RAM for Docker
- Host ports `8080` (Airflow UI) and `5433` (dev target PostgreSQL) available

## Quick Start

```bash
# 1. Clone the repository
git clone https://github.com/UdayKiran1504/customer_care_emails_pipeline.git
cd customer_care_emails_pipeline/yourname-project1

# 2. Copy environment templates
cp .env.example .env
cp ../extraction/customer_care_emails/.env.sample ../extraction/customer_care_emails/.env

# 3. Start Airflow and PostgreSQL containers
docker compose up -d
docker compose logs -f airflow-init
```

### Trigger the Pipeline

- **Airflow UI:** http://localhost:8080 (default login: `airflow` / `airflow` from `.env`)
- Unpause and trigger the `customer_care_emails_ingest` DAG in the UI, or run via CLI:

```bash
docker compose exec airflow-webserver airflow dags trigger customer_care_emails_ingest

# Check run and task status
docker compose exec airflow-webserver airflow dags list-runs -d customer_care_emails_ingest
```

### Verify Loaded Data

```bash
psql -h localhost -p 5433 -U target_user -d analytics \
  -c "SELECT email_status, count(*) FROM public.customer_care_emails GROUP BY 1;"
```

### Shut Down

```bash
docker compose down          # stop containers, keep data
docker compose down -v       # stop containers and remove database volumes
```

## Configuration

Copy `.env.example` and `extraction/customer_care_emails/.env.sample` to `.env` before running locally. Key variables include:

| Variable | Purpose |
|---|---|
| `AIRFLOW_UID` | Host UID for Airflow containers (`50000` default on Windows/WSL) |
| `_AIRFLOW_WWW_USER_USERNAME` / `_AIRFLOW_WWW_USER_PASSWORD` | Airflow web UI login |
| `PG_HOST`, `PG_PORT`, `PG_DB`, `PG_USER`, `PG_PASSWORD`, `PG_SCHEMA`, `PG_TABLE`, `PG_SSLMODE` | Target PostgreSQL connection and table |
| `DATASET_NAME`, `CSV_PATH`, `SCHEMA_YAML_PATH` | Dataset paths inside Airflow containers |
| `STATUS_COLUMN`, `STATUS_DONE_VALUE` | Processed-row marker (`email_status` = `completed`) |

> Never commit real `.env` files with production credentials (ignored via `.gitignore`).

## Documentation

- [Docker Environment Setup](./yourname-project1/README.md)
- [Dataset Pipeline Runbook & Troubleshooting](./extraction/customer_care_emails/README.md)
- [Dataset Manifest](./extraction/customer_care_emails/MANIFEST.md)
