# Bank Ledger Reconciliation Engine (High-Throughput PIX & TED)

A **Data Engineering and Banking Reconciliation** engine built to process and reconcile high-volume transaction events between a **Core Banking** system and a **Clearing House (BACEN/SPI)** with low latency, physical table partitioning, a **Dead Letter Queue (DLQ)**, and **LGPD** data protection.

```mermaid
flowchart LR
    A[Core Banking PIX/TED] --> B[(Bronze Layer Partitioned)]
    C[Clearing House SPI] --> B
    B --> D{Data Contract & LGPD SHA-256}
    D -->|Valid| E[(Silver Layer Partitioned)]
    D -->|Invalid| F[(Quarantine DLQ)]
    E --> G[Polars + SQL Engine]
    G --> H[(Gold Layer Reconciliation Ledger)]


## Architecture Highlights

1. **Vectorized Processing with Polars:** Uses **Polars** to validate, deduplicate, and hash large transaction batches without heavy single-thread memory bottlenecks.
2. **Declarative PostgreSQL Partitioning (`PARTITION BY RANGE`):** `bronze.raw_transactions` and `silver.clean_transactions` are partitioned by `event_date` to keep query latency predictable as historical volume grows.
3. **Dead Letter Queue (`quarantine.dead_letter_events`):** Malformed payloads or contract violations (such as non-positive amounts or missing IDs) are isolated with a rejection reason instead of failing the whole batch.
4. **Idempotency & ACID Upserts:** Reprocessing an operational window uses unique keys and `ON CONFLICT DO UPDATE` so accounting balances are not duplicated.
5. **PII Hashing for LGPD:** Taxpayer identifiers are hashed with a salted `SHA-256` digest before landing in the Silver layer.

## Local Execution & Tests

```bash
# 1. Start PostgreSQL 16 with partitioned schemas
docker compose up -d

# 2. Install dependencies and run test suite
pip install -r requirements.txt
pytest -v
