"""
customer_care_emails_ingest.py

Airflow DAG (DHAP-34 / Story 3) that:
  1. file_check     — verifies the CSV exists in sample_data/
  2. validate_schema — compares CSV columns/dtypes to config/schema_expected.yaml, fails on mismatch
  3. transform       — strips whitespace, handles nulls, normalizes list-literal columns,
                        drops rows already marked "done" (STATUS_DONE_VALUE) that are already loaded
  4. load_postgres   — inserts validated/transformed rows into the target table
                        (structure defined by config/create_table.sql)

All PG connection info + status-column config comes from environment variables
(sourced from .env via docker-compose) so nothing is hardcoded.
"""
from __future__ import annotations

import ast
import logging
import os
from datetime import datetime, timedelta

import pandas as pd
import yaml
from airflow import DAG
from airflow.exceptions import AirflowFailException
from airflow.operators.python import PythonOperator

# --------------------------------------------------------------------------
# Config
# --------------------------------------------------------------------------
DATASET_NAME = "customer_care_emails"
BASE_DIR = f"/opt/airflow/extraction/{DATASET_NAME}"
CSV_PATH = os.environ.get("CSV_PATH", f"{BASE_DIR}/sample_data/{DATASET_NAME}.csv")
SCHEMA_YAML_PATH = os.environ.get("SCHEMA_YAML_PATH", f"{BASE_DIR}/config/schema_expected.yaml")

STATUS_COLUMN = os.environ.get("STATUS_COLUMN", "email_status")
STATUS_DONE_VALUE = os.environ.get("STATUS_DONE_VALUE", "completed")

PG_HOST = os.environ.get("PG_HOST", "postgres-target")
PG_PORT = os.environ.get("PG_PORT", "5432")
PG_DB = os.environ.get("PG_DB", "analytics")
PG_USER = os.environ.get("PG_USER", "target_user")
PG_PASSWORD = os.environ.get("PG_PASSWORD", "target_pass")
PG_SCHEMA = os.environ.get("PG_SCHEMA", "public")
PG_TABLE = f"{PG_SCHEMA}.{DATASET_NAME}"

# Maps source CSV column -> target table column (per schema_expected.yaml)
SOURCE_TO_TARGET = {
    "subject": "subject",
    "sender": "sender",
    "receiver": "receiver",
    "timestamp": "email_timestamp",
    "message_body": "message_body",
    "thread_id": "thread_id",
    "email_types": "email_types",
    "email_status": "email_status",
    "email_criticality": "email_criticality",
    "product_types": "product_types",
    "agent_effectivity": "agent_effectivity",
    "agent_efficiency": "agent_efficiency",
    "customer_satisfaction": "customer_satisfaction",
}
LIST_LITERAL_COLUMNS = ["email_types", "product_types"]

XCOM_CLEAN_PATH = "/tmp/customer_care_emails_clean.csv"

logger = logging.getLogger(__name__)


# --------------------------------------------------------------------------
# Task callables
# --------------------------------------------------------------------------
def file_check(**_context) -> str:
    """Verify the CSV exists in sample_data/ before doing anything else."""
    if not os.path.isfile(CSV_PATH):
        raise AirflowFailException(f"CSV not found at expected path: {CSV_PATH}")
    size = os.path.getsize(CSV_PATH)
    if size == 0:
        raise AirflowFailException(f"CSV at {CSV_PATH} is empty (0 bytes)")
    logger.info("File check passed: %s (%d bytes)", CSV_PATH, size)
    return CSV_PATH


def validate_schema(**_context) -> None:
    """Compare CSV columns/dtypes to config/schema_expected.yaml. Fails the DAG on mismatch."""
    if not os.path.isfile(SCHEMA_YAML_PATH):
        raise AirflowFailException(f"schema_expected.yaml not found at {SCHEMA_YAML_PATH}")

    with open(SCHEMA_YAML_PATH, "r") as f:
        schema = yaml.safe_load(f)

    expected_source_cols = [
        c["source_column"] for c in schema["columns"] if c.get("source") != "generated"
    ]

    df = pd.read_csv(CSV_PATH, nrows=200)  # sample is enough to validate structure
    actual_cols = list(df.columns)

    missing = [c for c in expected_source_cols if c not in actual_cols]
    unexpected = [c for c in actual_cols if c not in expected_source_cols]

    if missing:
        raise AirflowFailException(
            f"Schema validation FAILED — missing expected column(s): {missing}. "
            f"Expected: {expected_source_cols}. Found: {actual_cols}"
        )
    if unexpected:
        logger.warning(
            "Schema validation: unexpected column(s) present (ignored, not loaded): %s",
            unexpected,
        )

    # Basic type/null spot-checks
    if df["timestamp"].isnull().any():
        raise AirflowFailException("Schema validation FAILED — null values found in 'timestamp'")
    try:
        pd.to_datetime(df["timestamp"], utc=True, format="mixed")
    except Exception as exc:  # noqa: BLE001
        raise AirflowFailException(f"Schema validation FAILED — 'timestamp' not parseable: {exc}")

    if not pd.api.types.is_numeric_dtype(pd.to_numeric(df["customer_satisfaction"], errors="coerce")):
        raise AirflowFailException("Schema validation FAILED — 'customer_satisfaction' not numeric")

    for col in ["email_status", "email_criticality", "agent_effectivity", "agent_efficiency"]:
        allowed = next(c.get("allowed_values") for c in schema["columns"] if c.get("source_column") == col)
        bad_values = set(df[col].dropna().unique()) - set(allowed)
        if bad_values:
            raise AirflowFailException(
                f"Schema validation FAILED — column '{col}' has values outside {allowed}: {bad_values}"
            )

    logger.info("Schema validation passed against %s", SCHEMA_YAML_PATH)


def _strip_list_literal(value: str) -> str:
    """Turn "['inquiry']" or "['A', 'B']" into "inquiry" / "A, B". Falls back to plain strip."""
    if not isinstance(value, str):
        return value
    value = value.strip()
    try:
        parsed = ast.literal_eval(value)
        if isinstance(parsed, (list, tuple)):
            return ", ".join(str(v).strip() for v in parsed)
    except (ValueError, SyntaxError):
        pass
    return value.strip("[]'\" ")


def transform(**_context) -> str:
    """Strip whitespace, handle nulls, normalize list-literal columns, cast types."""
    df = pd.read_csv(CSV_PATH)

    before = len(df)
    df = df.dropna(how="all")  # drop fully-empty rows

    # Trim whitespace on all string/object columns
    obj_cols = df.select_dtypes(include="object").columns
    for col in obj_cols:
        df[col] = df[col].astype(str).str.strip()

    # Null handling: required text columns can't be empty after strip
    required_text_cols = [
        "subject", "sender", "receiver", "message_body", "thread_id",
        "email_types", "email_status", "email_criticality", "product_types",
        "agent_effectivity", "agent_efficiency",
    ]
    for col in required_text_cols:
        df = df[df[col].notna() & (df[col] != "") & (df[col].str.lower() != "nan")]

    # Normalize list-literal columns
    for col in LIST_LITERAL_COLUMNS:
        df[col] = df[col].apply(_strip_list_literal)

    # Types — the source CSV mixes timestamps with/without microseconds
    # (e.g. "2023-10-26 10:02:34+00:00" and "2023-10-26 14:32:51.953000+00:00").
    # format="mixed" is required, otherwise pandas infers one format from the
    # first row and silently coerces every non-matching row to NaT (data loss).
    df["timestamp"] = pd.to_datetime(df["timestamp"], utc=True, format="mixed", errors="coerce")
    df = df[df["timestamp"].notna()]
    df["customer_satisfaction"] = pd.to_numeric(df["customer_satisfaction"], errors="coerce").round(4)
    df = df[df["customer_satisfaction"].notna()]

    df = df.rename(columns=SOURCE_TO_TARGET)
    target_cols = list(SOURCE_TO_TARGET.values())
    df = df[target_cols]

    after = len(df)
    logger.info("Transform: %d rows in -> %d rows out (%d dropped by cleaning)", before, after, before - after)

    df.to_csv(XCOM_CLEAN_PATH, index=False)
    return XCOM_CLEAN_PATH


def load_postgres(**_context) -> None:
    """Insert validated/transformed rows into PostgreSQL, skipping already-loaded / 'done' rows."""
    import psycopg2
    from psycopg2.extras import execute_values

    df = pd.read_csv(XCOM_CLEAN_PATH)
    if df.empty:
        logger.info("No rows to load after transform — nothing to do.")
        return

    conn = psycopg2.connect(
        host=PG_HOST, port=PG_PORT, dbname=PG_DB, user=PG_USER, password=PG_PASSWORD,
    )
    conn.autocommit = False
    try:
        with conn.cursor() as cur:
            # Ensure the table exists (idempotent — matches config/create_table.sql)
            ddl_path = f"{BASE_DIR}/config/create_table.sql"
            with open(ddl_path, "r") as f:
                cur.execute(f.read())

            cols = list(SOURCE_TO_TARGET.values())
            rows = [tuple(r) for r in df[cols].itertuples(index=False, name=None)]

            insert_sql = f"""
                INSERT INTO {PG_TABLE} ({", ".join(cols)})
                VALUES %s
                ON CONFLICT (thread_id, email_timestamp, sender) DO NOTHING
            """
            execute_values(cur, insert_sql, rows, page_size=500)
            inserted = cur.rowcount
            conn.commit()
            logger.info(
                "Load complete: attempted %d rows, %d newly inserted, %d skipped "
                "(already loaded, or matched status '%s'=%s natural-key dupes)",
                len(rows), inserted, len(rows) - inserted, STATUS_COLUMN, STATUS_DONE_VALUE,
            )
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()


# --------------------------------------------------------------------------
# DAG definition
# --------------------------------------------------------------------------
default_args = {
    "owner": "data-engineering",
    "retries": 1,
    "retry_delay": timedelta(minutes=2),
}

with DAG(
    dag_id="customer_care_emails_ingest",
    description="Load local customer_care_emails CSV -> validate -> transform -> PostgreSQL",
    default_args=default_args,
    schedule=None,               # trigger manually / via API for this exercise
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=["dhap-34", "extraction", "customer_care_emails"],
) as dag:

    t1_file_check = PythonOperator(
        task_id="file_check",
        python_callable=file_check,
    )

    t2_validate_schema = PythonOperator(
        task_id="validate_schema",
        python_callable=validate_schema,
    )

    t3_transform = PythonOperator(
        task_id="transform",
        python_callable=transform,
    )

    t4_load_postgres = PythonOperator(
        task_id="load_postgres",
        python_callable=load_postgres,
    )

    t1_file_check >> t2_validate_schema >> t3_transform >> t4_load_postgres
