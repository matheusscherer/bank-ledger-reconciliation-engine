import os
import re
import time

import polars as pl
import pytest

from src.extract.mock_generator import generate_banking_datasets
from src.main import run_pipeline
from src.transform.reconciliation_engine import (
    apply_quality_and_lgpd,
    hash_identifier,
    hash_pii,
    reconcile_ledgers,
)


@pytest.fixture(autouse=True)
def configure_test_hmac_key(monkeypatch):
    monkeypatch.setenv("DATA_IDENTIFIER_HMAC_KEY", "pytest-only-secret-key")


def test_hash_pii_uses_a_secret_key():
    token = hash_pii("SYNTHETIC-DOC-001", secret="first-test-key")

    assert token == hash_pii("SYNTHETIC-DOC-001", secret="first-test-key")
    assert token != hash_pii("SYNTHETIC-DOC-001", secret="second-test-key")
    assert len(token) == 64


def test_payer_documents_and_transaction_ids_are_pseudonymized():
    raw = pl.DataFrame(
        {
            "end_to_end_id": ["E001", "E002"],
            "event_date": ["2026-12-08", "2026-12-08"],
            "payment_rail": ["PIX", "PIX"],
            "amount": [100.0, -1.0],
            "payer_doc": ["SYNTHETIC-DOC-001", "SYNTHETIC-DOC-002"],
            "event_timestamp": [
                "2026-12-08T10:00:00Z",
                "2026-12-08T10:01:00Z",
            ],
            "source_system": ["CORE_BANKING", "CORE_BANKING"],
        }
    )

    valid, rejected = apply_quality_and_lgpd(raw)
    serialized_outputs = valid.write_json() + rejected.write_json()

    assert "payer_doc" not in valid.columns
    assert "payer_doc" not in rejected.columns
    assert "SYNTHETIC-DOC-" not in serialized_outputs
    assert "E001" not in serialized_outputs
    assert "E002" not in serialized_outputs
    assert valid["payer_doc_hash"][0] == hash_pii("SYNTHETIC-DOC-001")
    assert valid["end_to_end_id"][0] == hash_identifier(
        "E001", purpose="end_to_end_id"
    )
    assert rejected["end_to_end_id"][0] == hash_identifier(
        "E002", purpose="end_to_end_id"
    )


def test_duplicate_tie_breaking_is_independent_of_input_order():
    raw = pl.DataFrame(
        {
            "end_to_end_id": ["E001", "E001"],
            "event_date": ["2026-12-08", "2026-12-08"],
            "payment_rail": ["PIX", "PIX"],
            "amount": [100.0, 102.0],
            "payer_doc": ["SYNTHETIC-DOC-001", "SYNTHETIC-DOC-002"],
            "event_timestamp": [
                "2026-12-08T10:00:00Z",
                "2026-12-08T10:00:00Z",
            ],
            "source_system": ["CORE_BANKING", "CORE_BANKING"],
        }
    )

    forward, _ = apply_quality_and_lgpd(raw)
    reverse, _ = apply_quality_and_lgpd(raw.reverse())

    assert forward["amount"][0] == 102.0
    assert forward.equals(reverse)

def test_end_to_end_banking_reconciliation():
    started = time.perf_counter()
    core_raw, clearing_raw = generate_banking_datasets(n_records=100_000)
    core_silver, core_dlq = apply_quality_and_lgpd(core_raw)
    clearing_silver, clearing_dlq = apply_quality_and_lgpd(clearing_raw)
    gold_ledger = reconcile_ledgers(core_silver, clearing_silver)
    elapsed = time.perf_counter() - started

    assert len(core_dlq) == 50
    assert len(core_silver) == 100_000
    assert "payer_doc" not in core_silver.columns
    assert "payer_doc" not in core_dlq.columns
    assert "payer_doc_hash" in core_silver.columns
    assert "payer_doc_hash" in core_dlq.columns
    assert len(core_silver["payer_doc_hash"][0]) == 64
    assert len(core_silver["end_to_end_id"][0]) == 64
    assert "payer_doc" not in clearing_dlq.columns

    status_counts = dict(
        gold_ledger.group_by("reconciliation_status").len().iter_rows()
    )
    assert status_counts["MATCHED"] == 99_800
    assert status_counts["AMOUNT_MISMATCH"] == 150
    assert status_counts["MISSING_IN_CLEARING"] == 50
    assert elapsed < 10.0


def test_idempotency_of_deterministic_reconciliation():
    core_raw, clearing_raw = generate_banking_datasets(n_records=1_000)
    core_silver, _ = apply_quality_and_lgpd(core_raw)
    clearing_silver, _ = apply_quality_and_lgpd(clearing_raw)

    first_run = reconcile_ledgers(core_silver, clearing_silver)
    second_run = reconcile_ledgers(core_silver, clearing_silver)

    assert first_run.equals(second_run)


def test_missing_columns_fail_with_actionable_contract_error():
    with pytest.raises(ValueError, match="Missing required columns"):
        apply_quality_and_lgpd(pl.DataFrame({"amount": [1.0]}))


def test_orphan_clearing_and_deterministic_duplicate_resolution():
    core_raw = pl.DataFrame(
        {
            "end_to_end_id": ["E001", "E001"],
            "event_date": ["2026-12-08", "2026-12-08"],
            "payment_rail": ["PIX", "PIX"],
            "amount": [100.0, 102.0],
            "payer_doc": ["SYNTHETIC-DOC-001", "SYNTHETIC-DOC-001"],
            "event_timestamp": [
                "2026-12-08T10:00:00Z",
                "2026-12-08T10:02:00Z",
            ],
            "source_system": ["CORE_BANKING", "CORE_BANKING"],
        }
    )
    clearing_raw = pl.DataFrame(
        {
            "end_to_end_id": ["E001", "E999"],
            "event_date": ["2026-12-08", "2026-12-08"],
            "payment_rail": ["PIX", "PIX"],
            "amount": [102.0, 250.0],
            "payer_doc": ["SYNTHETIC-DOC-001", "SYNTHETIC-DOC-002"],
            "event_timestamp": [
                "2026-12-08T10:02:00Z",
                "2026-12-08T10:03:00Z",
            ],
            "source_system": ["BACEN_SPI", "BACEN_SPI"],
        }
    )

    core_silver, _ = apply_quality_and_lgpd(core_raw)
    clearing_silver, _ = apply_quality_and_lgpd(clearing_raw)
    assert len(core_silver) == 1
    assert core_silver["amount"][0] == 102.0

    gold = reconcile_ledgers(core_silver, clearing_silver)
    statuses = dict(
        zip(
            gold["end_to_end_id"].to_list(),
            gold["reconciliation_status"].to_list(),
        )
    )
    e001 = hash_identifier("E001", purpose="end_to_end_id")
    e999 = hash_identifier("E999", purpose="end_to_end_id")
    assert statuses[e001] == "MATCHED"
    assert statuses[e999] == "ORPHAN_CLEARING"
    assert (
        gold.filter(pl.col("end_to_end_id") == e999)["event_date"][0]
        == "2026-12-08"
    )


def test_pipeline_does_not_log_exception_content(monkeypatch, caplog):
    import src.main as pipeline

    private_value = "SYNTHETIC-DOC-DO-NOT-LOG"

    def fail_generation(*args, **kwargs):
        raise RuntimeError(private_value)

    monkeypatch.setattr(pipeline, "generate_banking_datasets", fail_generation)
    with pytest.raises(RuntimeError):
        run_pipeline(n_records=1)

    records = [
        record for record in caplog.records if record.getMessage() == "pipeline_failed"
    ]
    assert len(records) == 1
    assert records[0].data == {
        "run_id": records[0].data["run_id"],
        "error_type": "RuntimeError",
    }
    assert private_value not in str(records[0].data)
    assert records[0].exc_info is None

def test_cli_pipeline_dry_run():
    metrics = run_pipeline(n_records=500, persist=False)
    assert metrics["status"] == "SUCCESS"
    assert metrics["total_core"] == 500
    assert metrics["dlq_count"] == 50


@pytest.mark.skipif(not os.getenv("DATABASE_URL"), reason="DATABASE_URL not configured")
def test_postgres_upsert_and_dlq_are_idempotent():
    import psycopg

    dsn = os.environ["DATABASE_URL"]
    with psycopg.connect(dsn) as conn:
        conn.execute(
            "TRUNCATE TABLE gold.reconciliation_runs, "
            "gold.reconciliation_ledger, quarantine.dead_letter_events "
            "RESTART IDENTITY"
        )
        conn.commit()

    first_metrics = run_pipeline(n_records=200, persist=True, dsn=dsn)
    with psycopg.connect(dsn) as conn:
        first_ledger_count = conn.execute(
            "SELECT COUNT(*) FROM gold.reconciliation_ledger"
        ).fetchone()[0]
        first_dlq_count = conn.execute(
            "SELECT COUNT(*) FROM quarantine.dead_letter_events"
        ).fetchone()[0]
        raw_payloads = [
            row[0]
            for row in conn.execute(
                "SELECT raw_payload::text FROM quarantine.dead_letter_events"
            ).fetchall()
        ]
        identifiers = conn.execute(
            "SELECT end_to_end_id FROM gold.reconciliation_ledger LIMIT 5"
        ).fetchall()

    assert all("SYNTHETIC-DOC-" not in payload for payload in raw_payloads)
    assert all('"E00000000' not in payload for payload in raw_payloads)
    assert all(re.fullmatch(r"[0-9a-f]{64}", row[0]) for row in identifiers)

    second_metrics = run_pipeline(n_records=200, persist=True, dsn=dsn)
    with psycopg.connect(dsn) as conn:
        ledger_count = conn.execute(
            "SELECT COUNT(*) FROM gold.reconciliation_ledger"
        ).fetchone()[0]
        dlq_count = conn.execute(
            "SELECT COUNT(*) FROM quarantine.dead_letter_events"
        ).fetchone()[0]
        run_count = conn.execute(
            "SELECT COUNT(*) FROM gold.reconciliation_runs"
        ).fetchone()[0]

    assert first_metrics["status"] == second_metrics["status"] == "SUCCESS"
    assert ledger_count == first_ledger_count == 200
    assert dlq_count == first_dlq_count == 50
    assert run_count == 2
