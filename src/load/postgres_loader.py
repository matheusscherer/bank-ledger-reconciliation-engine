import json, os, polars as pl

DB_DSN = os.getenv("DATABASE_URL", "postgresql://de_bank:strong_ledger_password@localhost:5432/financial_reconciliation")

def upsert_gold_ledger(gold_df: pl.DataFrame, dsn: str = DB_DSN) -> int:
    import psycopg
    sql = "INSERT INTO gold.reconciliation_ledger (end_to_end_id, event_date, core_amount, clearing_amount, discrepancy_amount, reconciliation_status) VALUES (%s,%s,%s,%s,%s,%s) ON CONFLICT (end_to_end_id) DO UPDATE SET core_amount=EXCLUDED.core_amount, clearing_amount=EXCLUDED.clearing_amount, discrepancy_amount=EXCLUDED.discrepancy_amount, reconciliation_status=EXCLUDED.reconciliation_status, reconciled_at=CURRENT_TIMESTAMP;"
    batch = [(r["end_to_end_id"], r["event_date"], r["core_amount"], r["clearing_amount"], r["discrepancy_amount"], r["reconciliation_status"]) for r in gold_df.iter_rows(named=True)]
    with psycopg.connect(dsn) as conn:
        with conn.cursor() as cur:
            cur.executemany(sql, batch)
        conn.commit()
    return len(batch)

def insert_dlq_events(dlq_df: pl.DataFrame, dsn: str = DB_DSN) -> int:
    if dlq_df.is_empty():
        return 0
    import psycopg
    sql = "INSERT INTO quarantine.dead_letter_events (source_system, raw_payload, rejection_reason) VALUES (%s, %s::jsonb, %s);"
    batch = [(r.get("source_system", "UNKNOWN"), json.dumps(r, default=str), r["rejection_reason"]) for r in dlq_df.iter_rows(named=True)]
    with psycopg.connect(dsn) as conn:
        with conn.cursor() as cur:
            cur.executemany(sql, batch)
        conn.commit()
    return len(batch)

def log_reconciliation_run(metrics: dict, dsn: str = DB_DSN) -> None:
    import psycopg
    sql = "INSERT INTO gold.reconciliation_runs (run_id, started_at, finished_at, total_core, total_clearing, matched_count, mismatch_count, missing_count, orphan_count, dlq_count, status) VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s);"
    with psycopg.connect(dsn) as conn:
        with conn.cursor() as cur:
            cur.execute(sql, (metrics["run_id"], metrics["started_at"], metrics["finished_at"], metrics["total_core"], metrics["total_clearing"], metrics["matched_count"], metrics["mismatch_count"], metrics["missing_count"], metrics["orphan_count"], metrics["dlq_count"], metrics["status"]))
        conn.commit()
