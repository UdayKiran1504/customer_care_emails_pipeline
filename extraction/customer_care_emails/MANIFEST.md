# Dataset Manifest — customer_care_emails

| Field | Value |
|---|---|
| **Dataset name** | `customer_care_emails` |
| **Local CSV folder path** | `extraction/customer_care_emails/sample_data/` |
| **CSV file** | `customer_care_emails.csv` |
| **Target table** | `public.customer_care_emails` |
| **Target database** | External PostgreSQL (see `.env.sample`) |
| **Row count (sample)** | 2,259 |
| **Analysis status (source sheet)** | Complete |
| **Status field used for idempotent skip** | `email_status` (value: `completed` = already processed / done) |
| **Owner** | Data Engineering Intern — DHAP-34 |
| **Related epic** | EPIC: Build Data Pipeline — Local CSV → PostgreSQL via Dockerized Airflow (DHAP-34) |

## Description

This dataset contains customer support / care email records for the "Aetheros"
product suite (Mercury Language, API Development, IAM service, API monitoring,
Cloud management). Each row is a single email in a support thread, along with
categorization metadata (type, criticality, product area) and agent
performance / customer satisfaction scores.

## Columns (source CSV)

`subject, sender, receiver, timestamp, message_body, thread_id, email_types,
email_status, email_criticality, product_types, agent_effectivity,
agent_efficiency, customer_satisfaction`

Note: `email_types` and `product_types` arrive as Python-list-literal strings
(e.g. `['inquiry']`, `['API Development', 'IAM service']`). The DAG's
transform step normalizes these into clean comma-separated text before load
(see `config/schema_expected.yaml` and the ingest DAG).

## Folder layout

```
extraction/customer_care_emails/
  MANIFEST.md
  .env.sample
  config/
    schema_expected.yaml
    create_table.sql
  sample_data/
    customer_care_emails.csv
  dags/
    customer_care_emails_ingest.py
  logs/
  README.md
```
