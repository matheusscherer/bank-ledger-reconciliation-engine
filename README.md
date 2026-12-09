# Bank Ledger Reconciliation Engine

A portfolio prototype that compares synthetic transaction events from a core banking source and a clearing source, classifies discrepancies, and writes a reconciliation ledger to PostgreSQL.

> This repository uses synthetic data. It is not connected to a bank, does not process customer transactions, and does not claim regulatory certification or measured business ROI.

## Business problem

Operations teams need a repeatable way to identify matched payments, amount differences, missing clearing records, and orphan clearing events.

## Implemented flow

```mermaid
flowchart LR
    A[Synthetic core events] --> C[Required-field and amount checks]
    B[Synthetic clearing events] --> C
    C -->|valid| D[Purpose-scoped HMAC pseudonymization]
    C -->|invalid| E[Quarantine with fingerprint]
    D --> F[Polars full reconciliation by ID and event date]
    F --> G[(PostgreSQL Gold ledger)]
    E --> H[(PostgreSQL DLQ)]
    F --> I[Run metrics and JSON logs]
```

The SQL file also defines partitioned Bronze and Silver tables as a schema foundation. The current Python pipeline does not persist records into those two layers; it transforms the generated input in memory and persists the Gold ledger, quarantine events, and run metrics.

## Reliability and privacy controls

- Latest event timestamp wins for duplicate source records with the same transaction ID, source, and event date; amount and pseudonymized document provide stable tie-breakers when timestamps match.
- Gold rows use `(end_to_end_id, event_date)` as their key and are upserted, so rerunning the same input updates the same ledger rows.
- Quarantine events receive a deterministic fingerprint; repeated rejected events are inserted once.
- Payer documents and transaction IDs are converted with purpose-scoped HMAC-SHA-256 using `DATA_IDENTIFIER_HMAC_KEY`; the raw values are removed before valid or rejected rows continue. The shared key context for transaction IDs preserves cross-source matching, while separate purpose labels prevent token reuse between fields.
- Quarantine JSON and Gold rows store pseudonymized transaction IDs; transient ingestion UUIDs and raw payer documents are excluded from quarantine payloads. Logs contain run metrics and exception types, not exception messages that could carry row values.\n- This is deterministic pseudonymization, not anonymization or proof of LGPD compliance. Protect and rotate the key; do not reuse it across unrelated systems.
- The current data contract requires `amount`, `end_to_end_id`, `event_date`, `event_timestamp`, `payer_doc`, and `source_system`. Invalid amount and missing transaction ID are quarantined.

## Stack

Python 3.10+ · Polars · PostgreSQL · psycopg · Docker Compose · pytest · GitHub Actions

## Run locally (PowerShell)

1. Copy `.env.example` to `.env` and replace both placeholder secrets.
2. Create a virtual environment and install dependencies:

```powershell
py -3.12 -m venv .venv
& .\.venv\Scripts\python.exe -m pip install --upgrade pip
& .\.venv\Scripts\python.exe -m pip install -r requirements.txt
```

3. Start PostgreSQL and run the checks:

```powershell
docker compose up -d postgres
& .\.venv\Scripts\python.exe -m pytest -v
```

4. Run a persisted synthetic batch:

```powershell
& .\.venv\Scripts\python.exe -m src.main --records 1000 --persist
```

For a dry run, omit `--persist`. Never commit `.env`.

## Tests and performance

The suite covers pseudonymization, required-column validation, duplicate selection, reconciliation outcomes, and repeated database persistence. CI also checks the synthetic 100,000-row case under a 10-second regression threshold. That threshold is an environment-dependent test guard, not a production capacity benchmark.

No client data or measured hours saved are included in this project.

## Known limitations and next steps

- Bronze and Silver persistence is not wired into the current pipeline.
- The synthetic generator does not model production traffic patterns or all banking edge cases.
- The contract does not yet validate every field's type, date format, currency, or source-specific rules.
- Add isolated database fixtures and expand malformed-input and failure-recovery tests before presenting this as production-ready.

## License

MIT
