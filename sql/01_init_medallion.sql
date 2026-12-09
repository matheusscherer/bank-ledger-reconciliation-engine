CREATE SCHEMA IF NOT EXISTS bronze;
CREATE SCHEMA IF NOT EXISTS quarantine;
CREATE SCHEMA IF NOT EXISTS silver;
CREATE SCHEMA IF NOT EXISTS gold;

-- Bronze is a schema foundation; the current demo pipeline does not persist this layer.
CREATE TABLE IF NOT EXISTS bronze.raw_transactions (
    ingestion_id UUID NOT NULL,
    event_date DATE NOT NULL,
    source_system VARCHAR(30) NOT NULL,
    raw_payload JSONB NOT NULL,
    ingested_at TIMESTAMP WITH TIME ZONE DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (ingestion_id, event_date)
) PARTITION BY RANGE (event_date);

CREATE TABLE IF NOT EXISTS bronze.raw_transactions_default
    PARTITION OF bronze.raw_transactions DEFAULT;

CREATE TABLE IF NOT EXISTS quarantine.dead_letter_events (
    dlq_id SERIAL PRIMARY KEY,
    source_system VARCHAR(30) NOT NULL,
    raw_payload JSONB NOT NULL,
    rejection_reason TEXT NOT NULL,
    rejected_at TIMESTAMP WITH TIME ZONE DEFAULT CURRENT_TIMESTAMP
);

-- A nullable fingerprint permits existing rows to remain untouched during migration.
ALTER TABLE quarantine.dead_letter_events
    ADD COLUMN IF NOT EXISTS event_fingerprint CHAR(64);

CREATE UNIQUE INDEX IF NOT EXISTS idx_dlq_event_fingerprint
    ON quarantine.dead_letter_events (event_fingerprint);

CREATE TABLE IF NOT EXISTS silver.clean_transactions (
    end_to_end_id VARCHAR(64) NOT NULL,
    event_date DATE NOT NULL,
    payment_rail VARCHAR(20) NOT NULL,
    amount NUMERIC(18, 2) NOT NULL CHECK (amount > 0),
    payer_doc_hash VARCHAR(64),
    event_timestamp TIMESTAMP WITH TIME ZONE NOT NULL,
    source_system VARCHAR(30) NOT NULL,
    PRIMARY KEY (end_to_end_id, source_system, event_date)
) PARTITION BY RANGE (event_date);

CREATE TABLE IF NOT EXISTS silver.clean_transactions_default
    PARTITION OF silver.clean_transactions DEFAULT;

-- Gold is keyed by transaction identifier and event date to support repeated IDs over time.
CREATE TABLE IF NOT EXISTS gold.reconciliation_ledger (
    end_to_end_id VARCHAR(64) NOT NULL,
    event_date DATE NOT NULL,
    core_amount NUMERIC(18, 2),
    clearing_amount NUMERIC(18, 2),
    discrepancy_amount NUMERIC(18, 2) DEFAULT 0.00,
    reconciliation_status VARCHAR(30) NOT NULL,
    reconciled_at TIMESTAMP WITH TIME ZONE DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (end_to_end_id, event_date)
);

-- Migrate databases initialized with the earlier single-column primary key.
ALTER TABLE gold.reconciliation_ledger
    DROP CONSTRAINT IF EXISTS reconciliation_ledger_pkey;
ALTER TABLE gold.reconciliation_ledger
    ADD CONSTRAINT reconciliation_ledger_pkey PRIMARY KEY (end_to_end_id, event_date);

CREATE INDEX IF NOT EXISTS idx_gold_recon_status_date
    ON gold.reconciliation_ledger(reconciliation_status, event_date);

CREATE TABLE IF NOT EXISTS gold.reconciliation_runs (
    run_id UUID PRIMARY KEY,
    started_at TIMESTAMP WITH TIME ZONE NOT NULL,
    finished_at TIMESTAMP WITH TIME ZONE NOT NULL,
    total_core INTEGER NOT NULL,
    total_clearing INTEGER NOT NULL,
    matched_count INTEGER NOT NULL,
    mismatch_count INTEGER NOT NULL,
    missing_count INTEGER NOT NULL,
    orphan_count INTEGER NOT NULL,
    dlq_count INTEGER NOT NULL,
    status VARCHAR(20) NOT NULL
);
