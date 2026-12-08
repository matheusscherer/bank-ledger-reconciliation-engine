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
