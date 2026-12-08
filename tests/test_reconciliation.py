import os, time, pytest
import polars as pl
from src.extract.mock_generator import generate_banking_datasets
from src.transform.reconciliation_engine import apply_quality_and_lgpd, reconcile_ledgers
from src.load.postgres_loader import upsert_gold_ledger
from src.main import run_pipeline

def test_end_to_end_banking_reconciliation():
    t0 = time.perf_counter()
    core_raw, clearing_raw = generate_banking_datasets(n_records=100_000)
    core_silver, core_dlq = apply_quality_and_lgpd(core_raw)
    clearing_silver, _ = apply_quality_and_lgpd(clearing_raw)
    assert len(core_dlq) == 50
    assert len(core_silver) == 100_000
    assert "payer_doc" not in core_silver.columns
    assert len(core_silver["payer_doc_hash"][0]) == 64
    gold_ledger = reconcile_ledgers(core_silver, clearing_silver)
    elapsed = time.perf_counter() - t0
    status_counts = dict(gold_ledger.group_by("reconciliation_status").len().iter_rows())
    assert status_counts["MATCHED"] == 99_800
    assert status_counts["AMOUNT_MISMATCH"] == 150
    assert status_counts["MISSING_IN_CLEARING"] == 50
    assert elapsed < 10.0

def test_idempotency():
    core_raw, clearing_raw = generate_banking_datasets(n_records=1_000)
    core_silver, _ = apply_quality_and_lgpd(core_raw)
    clearing_silver, _ = apply_quality_and_lgpd(clearing_raw)
    run_1 = reconcile_ledgers(core_silver, clearing_silver)
    run_2 = reconcile_ledgers(core_silver, clearing_silver)
    assert run_1.equals(run_2)

def test_orphan_clearing_and_deduplication():
    core_raw = pl.DataFrame({"end_to_end_id": ["E001", "E001"], "event_date": ["2026-12-08", "2026-12-08"], "payment_rail": ["PIX", "PIX"], "amount": [100.0, 100.0], "payer_doc": ["12345678901", "12345678901"], "event_timestamp": ["2026-12-08T10:00:00Z", "2026-12-08T10:00:00Z"], "source_system": ["CORE_BANKING", "CORE_BANKING"]})
    clearing_raw = pl.DataFrame({"end_to_end_id": ["E001", "E999"], "event_date": ["2026-12-08", "2026-12-08"], "payment_rail": ["PIX", "PIX"], "amount": [100.0, 250.0], "payer_doc": ["12345678901", "98765432100"], "event_timestamp": ["2026-12-08T10:00:00Z", "2026-12-08T10:01:00Z"], "source_system": ["BACEN_SPI", "BACEN_SPI"]})
    core_silver, _ = apply_quality_and_lgpd(core_raw)
    clearing_silver, _ = apply_quality_and_lgpd(clearing_raw)
    assert len(core_silver) == 1
    gold = reconcile_ledgers(core_silver, clearing_silver)
    statuses = dict(zip(gold["end_to_end_id"].to_list(), gold["reconciliation_status"].to_list()))
    assert statuses["E001"] == "MATCHED"
    assert statuses["E999"] == "ORPHAN_CLEARING"
    assert gold.filter(pl.col("end_to_end_id") == "E999")["event_date"][0] == "2026-12-08"

def test_cli_pipeline_dry_run():
    metrics = run_pipeline(n_records=500, persist=False)
    assert metrics["status"] == "SUCCESS"
    assert metrics["total_core"] == 500
    assert metrics["dlq_count"] == 50
@pytest.mark.skipif(not os.getenv("DATABASE_URL"), reason="DATABASE_URL not configured")
def test_postgres_acid_upsert_idempotency():
    import psycopg
    dsn = os.environ["DATABASE_URL"]
    metrics = run_pipeline(n_records=200, persist=True, dsn=dsn)
    assert metrics["status"] == "SUCCESS"
    core_raw, clearing_raw = generate_banking_datasets(n_records=200)
    core_silver, _ = apply_quality_and_lgpd(core_raw)
    clearing_silver, _ = apply_quality_and_lgpd(clearing_raw)
    gold = reconcile_ledgers(core_silver, clearing_silver)
    upsert_gold_ledger(gold, dsn=dsn)
    with psycopg.connect(dsn) as conn:
        count = conn.execute("SELECT COUNT(*) FROM gold.reconciliation_ledger").fetchone()[0]
        runs = conn.execute("SELECT COUNT(*) FROM gold.reconciliation_runs").fetchone()[0]
    assert count == 200
    assert runs == 1
