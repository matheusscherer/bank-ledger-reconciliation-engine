import argparse
import json
import logging
import sys
import uuid
from datetime import datetime, timezone
from typing import Any

from dotenv import load_dotenv

load_dotenv()

from src.extract.mock_generator import generate_banking_datasets
from src.load.postgres_loader import (
    DB_DSN,
    insert_dlq_events,
    log_reconciliation_run,
    upsert_gold_ledger,
)
from src.transform.reconciliation_engine import (
    apply_quality_and_lgpd,
    reconcile_ledgers,
)


class JsonFormatter(logging.Formatter):
    """Render each log event as one valid JSON object."""

    def format(self, record: logging.LogRecord) -> str:
        payload: dict[str, Any] = {
            "timestamp": datetime.fromtimestamp(
                record.created, timezone.utc
            ).isoformat(),
            "level": record.levelname,
            "event": record.getMessage(),
        }
        event_data = getattr(record, "data", None)
        if event_data is not None:
            payload["data"] = event_data
        if record.exc_info:
            payload["exception"] = self.formatException(record.exc_info)
        return json.dumps(payload, default=str, sort_keys=True)


handler = logging.StreamHandler(sys.stdout)
handler.setFormatter(JsonFormatter())
logging.basicConfig(level=logging.INFO, handlers=[handler], force=True)
logger = logging.getLogger(__name__)


def run_pipeline(
    n_records: int = 100_000,
    persist: bool = False,
    dsn: str | None = DB_DSN,
) -> dict[str, Any]:
    run_id = str(uuid.uuid4())
    started_at = datetime.now(timezone.utc)

    try:
        core_raw, clearing_raw = generate_banking_datasets(n_records=n_records)
        core_silver, core_dlq = apply_quality_and_lgpd(core_raw)
        clearing_silver, clearing_dlq = apply_quality_and_lgpd(clearing_raw)
        gold_ledger = reconcile_ledgers(core_silver, clearing_silver)
        counts = dict(
            gold_ledger.group_by("reconciliation_status").len().iter_rows()
        )

        finished_at = datetime.now(timezone.utc)
        metrics: dict[str, Any] = {
            "run_id": run_id,
            "started_at": started_at.isoformat(),
            "finished_at": finished_at.isoformat(),
            "total_core": len(core_silver),
            "total_clearing": len(clearing_silver),
            "matched_count": counts.get("MATCHED", 0),
            "mismatch_count": counts.get("AMOUNT_MISMATCH", 0),
            "missing_count": counts.get("MISSING_IN_CLEARING", 0),
            "orphan_count": counts.get("ORPHAN_CLEARING", 0),
            "dlq_count": len(core_dlq) + len(clearing_dlq),
            "status": "SUCCESS",
        }

        if persist:
            upsert_gold_ledger(gold_ledger, dsn=dsn)
            insert_dlq_events(core_dlq, dsn=dsn)
            insert_dlq_events(clearing_dlq, dsn=dsn)
            log_reconciliation_run(metrics, dsn=dsn)

        logger.info("pipeline_completed", extra={"data": metrics})
        return metrics
    except Exception as exc:
        logger.exception(
            "pipeline_failed",
            extra={"data": {"run_id": run_id, "error": str(exc)}},
        )
        raise


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Synthetic banking ledger reconciliation pipeline"
    )
    parser.add_argument("--records", type=int, default=100_000)
    parser.add_argument("--persist", action="store_true")
    parser.add_argument("--dsn", default=DB_DSN)
    args = parser.parse_args()
    run_pipeline(n_records=args.records, persist=args.persist, dsn=args.dsn)


if __name__ == "__main__":
    main()
