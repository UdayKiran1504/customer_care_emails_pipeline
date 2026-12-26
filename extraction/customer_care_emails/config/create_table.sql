-- ---------------------------------------------------------------------------
-- create_table.sql
-- Target table DDL for the customer_care_emails dataset (external PostgreSQL).
-- Matches config/schema_expected.yaml.
-- ---------------------------------------------------------------------------

CREATE TABLE IF NOT EXISTS public.customer_care_emails (
    id                      SERIAL PRIMARY KEY,
    subject                 TEXT            NOT NULL,
    sender                  TEXT            NOT NULL,
    receiver                TEXT            NOT NULL,
    email_timestamp         TIMESTAMPTZ     NOT NULL,
    message_body            TEXT            NOT NULL,
    thread_id               TEXT            NOT NULL,
    email_types             TEXT            NOT NULL,
    email_status            TEXT            NOT NULL,
    email_criticality       TEXT            NOT NULL,
    product_types           TEXT            NOT NULL,
    agent_effectivity       TEXT            NOT NULL,
    agent_efficiency        TEXT            NOT NULL,
    customer_satisfaction   NUMERIC(6,4)    NOT NULL,
    ingested_at             TIMESTAMPTZ     NOT NULL DEFAULT now(),

    CONSTRAINT chk_email_status
        CHECK (email_status IN ('ongoing', 'completed')),
    CONSTRAINT chk_email_criticality
        CHECK (email_criticality IN ('low', 'medium', 'high')),
    CONSTRAINT chk_agent_effectivity
        CHECK (agent_effectivity IN ('very low', 'low', 'medium', 'high', 'very high')),
    CONSTRAINT chk_agent_efficiency
        CHECK (agent_efficiency IN ('very low', 'low', 'medium', 'high', 'very high'))
);

-- Speeds up the DAG's idempotent-skip check (dedupe on thread_id + timestamp)
CREATE UNIQUE INDEX IF NOT EXISTS uq_customer_care_emails_natural_key
    ON public.customer_care_emails (thread_id, email_timestamp, sender);

CREATE INDEX IF NOT EXISTS idx_customer_care_emails_status
    ON public.customer_care_emails (email_status);

CREATE INDEX IF NOT EXISTS idx_customer_care_emails_criticality
    ON public.customer_care_emails (email_criticality);
