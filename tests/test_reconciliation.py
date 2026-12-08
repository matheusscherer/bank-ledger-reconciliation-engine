import time
from src.extract.mock_generator import generate_banking_datasets
from src.transform.reconciliation_engine import apply_quality_and_lgpd, reconcile_ledgers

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
