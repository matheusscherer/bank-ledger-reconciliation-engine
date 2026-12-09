import hashlib
import json
import os
from typing import Any

import polars as pl
import psycopg
from dotenv import load_dotenv

load_dotenv()

DB_DSN = os.getenv("DATABASE_URL")


def _resolve_dsn(dsn: str | None = None) -> str:
    resolved = dsn or DB_DSN
    if not resolved:
        raise RuntimeError("DATABASE_URL must be configured before database access")
    return resolved


def _event_fingerprint(source_system: str, payload: dict[str, Any], reason: str) -> str:
    canonical = json.dumps(
        [source_system, payload, reason],
        sort_keys=True,
        separators=(",", ":"),
        default=str,
    )
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


def upsert_gold_ledger(gold_df: pl.DataFrame, dsn: str | None = None) -> int:
    sql = """
        INSERT INTO gold.reconciliation_ledger (
            end_to_end_id,
            event_date,
            core_amount,
            clearing_amount,
            discrepancy_amount,
            reconciliation_status
        )
        VALUES (%s, %s, %s, %s, %s, %s)
        ON CONFLICT (end_to_end_id, event_date) DO UPDATE SET
            core_amount = EXCLUDED.core_amount,
            clearing_amount = EXCLUDED.clearing_amount,
            discrepancy_amount = EXCLUDED.discrepancy_amount,
            reconciliation_status = EXCLUDED.reconciliation_status,
            reconciled_at = CURRENT_TIMESTAMP
    """
    batch = [
        (
            row["end_to_end_id"],
            row["event_date"],
            row["core_amount"],
            row["clearing_amount"],
            row["discrepancy_amount"],
            row["reconciliation_status"],
        )
        for row in gold_df.iter_rows(named=True)
    ]

    with psycopg.connect(_resolve_dsn(dsn)) as conn:
        with conn.cursor() as cursor:
            cursor.executemany(sql, batch)
            inserted_or_updated = cursor.rowcount
        conn.commit()
    return inserted_or_updated


def insert_dlq_events(dlq_df: pl.DataFrame, dsn: str | None = None) -> int:
    if dlq_df.is_empty():
        return 0

    sql = """
        INSERT INTO quarantine.dead_letter_events (
            source_system,
            raw_payload,
            rejection_reason,
            event_fingerprint
        )
        VALUES (%s, %s::jsonb, %s, %s)
        ON CONFLICT (event_fingerprint) DO NOTHING
    """
    batch = []
    for row in dlq_df.iter_rows(named=True):
        source_system = row.get("source_system", "UNKNOWN")
        reason = row["rejection_reason"]
        fingerprint_payload = {
            key: value for key, value in row.items() if key != "ingestion_id"
        }
        raw_payload = json.dumps(fingerprint_payload, sort_keys=True, default=str)
        fingerprint = _event_fingerprint(source_system, fingerprint_payload, reason)
        batch.append((source_system, raw_payload, reason, fingerprint))

    with psycopg.connect(_resolve_dsn(dsn)) as conn:
        with conn.cursor() as cursor:
            cursor.executemany(sql, batch)
            inserted = cursor.rowcount
        conn.commit()
    return inserted


def log_reconciliation_run(metrics: dict[str, Any], dsn: str | None = None) -> None:
    sql = """
        INSERT INTO gold.reconciliation_runs (
            run_id,
            started_at,
            finished_at,
            total_core,
            total_clearing,
            matched_count,
            mismatch_count,
            missing_count,
            orphan_count,
            dlq_count,
            status
        )
        VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
    """
    values = (
        metrics["run_id"],
        metrics["started_at"],
        metrics["finished_at"],
        metrics["total_core"],
        metrics["total_clearing"],
        metrics["matched_count"],
        metrics["mismatch_count"],
        metrics["missing_count"],
        metrics["orphan_count"],
        metrics["dlq_count"],
        metrics["status"],
    )

    with psycopg.connect(_resolve_dsn(dsn)) as conn:
        with conn.cursor() as cursor:
            cursor.execute(sql, values)
        conn.commit()
