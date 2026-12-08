import psycopg, polars as pl

DB_DSN = 'postgresql://de_bank:strong_ledger_password@localhost:5432/financial_reconciliation'

def upsert_gold_ledger(gold_df: pl.DataFrame, dsn: str = DB_DSN) -> int:
    sql = 'INSERT INTO gold.reconciliation_ledger (end_to_end_id, event_date, core_amount, clearing_amount, discrepancy_amount, reconciliation_status) VALUES (%s,%s,%s,%s,%s,%s) ON CONFLICT (end_to_end_id) DO UPDATE SET core_amount=EXCLUDED.core_amount, clearing_amount=EXCLUDED.clearing_amount, discrepancy_amount=EXCLUDED.discrepancy_amount, reconciliation_status=EXCLUDED.reconciliation_status, reconciled_at=CURRENT_TIMESTAMP;'
    batch = [(r['end_to_end_id'], r['event_date'], r['core_amount'], r['clearing_amount'], r['discrepancy_amount'], r['reconciliation_status']) for r in gold_df.iter_rows(named=True)]
    with psycopg.connect(dsn) as conn:
        with conn.cursor() as cur:
            cur.executemany(sql, batch)
        conn.commit()
    return len(batch)
