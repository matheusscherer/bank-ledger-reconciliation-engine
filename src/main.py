import argparse, json, logging, uuid
from datetime import datetime, timezone
from src.extract.mock_generator import generate_banking_datasets
from src.transform.reconciliation_engine import apply_quality_and_lgpd, reconcile_ledgers
from src.load.postgres_loader import DB_DSN, upsert_gold_ledger, insert_dlq_events, log_reconciliation_run

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
logger = logging.getLogger(__name__)

def run_pipeline(n_records: int = 100_000, persist: bool = False, dsn: str = DB_DSN) -> dict:
    run_id = str(uuid.uuid4())
    started_at = datetime.now(timezone.utc)
    core_raw, clearing_raw = generate_banking_datasets(n_records=n_records)
    core_silver, core_dlq = apply_quality_and_lgpd(core_raw)
    clearing_silver, clearing_dlq = apply_quality_and_lgpd(clearing_raw)
    gold_ledger = reconcile_ledgers(core_silver, clearing_silver)
    counts = dict(gold_ledger.group_by("reconciliation_status").len().iter_rows())
    finished_at = datetime.now(timezone.utc)
    metrics = {"run_id": run_id, "started_at": started_at.isoformat(), "finished_at": finished_at.isoformat(), "total_core": len(core_silver), "total_clearing": len(clearing_silver), "matched_count": counts.get("MATCHED", 0), "mismatch_count": counts.get("AMOUNT_MISMATCH", 0), "missing_count": counts.get("MISSING_IN_CLEARING", 0), "orphan_count": counts.get("ORPHAN_CLEARING", 0), "dlq_count": len(core_dlq) + len(clearing_dlq), "status": "SUCCESS"}
    if persist:
        upsert_gold_ledger(gold_ledger, dsn=dsn)
        insert_dlq_events(core_dlq, dsn=dsn)
        insert_dlq_events(clearing_dlq, dsn=dsn)
        log_reconciliation_run(metrics, dsn=dsn)
    logger.info(json.dumps(metrics))
    return metrics

if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Bank Ledger Reconciliation Pipeline")
    parser.add_argument("--records", type=int, default=100_000)
    parser.add_argument("--persist", action="store_true")
    args = parser.parse_args()
    run_pipeline(n_records=args.records, persist=args.persist)
