CREATE SCHEMA IF NOT EXISTS bronze;
CREATE SCHEMA IF NOT EXISTS quarantine;
CREATE SCHEMA IF NOT EXISTS silver;
CREATE SCHEMA IF NOT EXISTS gold;

-- 1. BRONZE: Ingestão bruta append-only particionada por data
CREATE TABLE IF NOT EXISTS bronze.raw_transactions (
    ingestion_id UUID NOT NULL,
    event_date DATE NOT NULL,
    source_system VARCHAR(30) NOT NULL, -- CORE_BANKING vs BACEN_SPI
    raw_payload JSONB NOT NULL,
    ingested_at TIMESTAMP WITH TIME ZONE DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (ingestion_id, event_date)
) PARTITION BY RANGE (event_date);

CREATE TABLE IF NOT EXISTS bronze.raw_transactions_default PARTITION OF bronze.raw_transactions DEFAULT;

-- 2. QUARANTINE (Dead Letter Queue): Registros rejeitados por quebra de contrato
CREATE TABLE IF NOT EXISTS quarantine.dead_letter_events (
    dlq_id SERIAL PRIMARY KEY,
    source_system VARCHAR(30) NOT NULL,
    raw_payload JSONB NOT NULL,
    rejection_reason TEXT NOT NULL,
    rejected_at TIMESTAMP WITH TIME ZONE DEFAULT CURRENT_TIMESTAMP
);

-- 3. SILVER: Dados limpos, deduplicados e com PII anonimizada (LGPD)
CREATE TABLE IF NOT EXISTS silver.clean_transactions (
    end_to_end_id VARCHAR(64) NOT NULL,
    event_date DATE NOT NULL,
    payment_rail VARCHAR(20) NOT NULL,
    amount NUMERIC(18, 2) NOT NULL CHECK (amount > 0),
    payer_doc_hash VARCHAR(64) NOT NULL,
    event_timestamp TIMESTAMP WITH TIME ZONE NOT NULL,
    source_system VARCHAR(30) NOT NULL,
    PRIMARY KEY (end_to_end_id, source_system, event_date)
) PARTITION BY RANGE (event_date);

CREATE TABLE IF NOT EXISTS silver.clean_transactions_default PARTITION OF silver.clean_transactions DEFAULT;

-- 4. GOLD: Ledger de Reconciliação Bancária & Auditoria Contábil
CREATE TABLE IF NOT EXISTS gold.reconciliation_ledger (
    end_to_end_id VARCHAR(64) PRIMARY KEY,
    event_date DATE NOT NULL,
    core_amount NUMERIC(18, 2),
    clearing_amount NUMERIC(18, 2),
    discrepancy_amount NUMERIC(18, 2) DEFAULT 0.00,
    reconciliation_status VARCHAR(30) NOT NULL, -- MATCHED, AMOUNT_MISMATCH, MISSING_IN_CLEARING, ORPHAN_CLEARING
    reconciled_at TIMESTAMP WITH TIME ZONE DEFAULT CURRENT_TIMESTAMP
);

CREATE INDEX idx_gold_recon_status_date ON gold.reconciliation_ledger(reconciliation_status, event_date);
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
