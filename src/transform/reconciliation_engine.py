import hashlib
import hmac
import os
from typing import Optional

import polars as pl
from dotenv import load_dotenv

load_dotenv()

DATA_IDENTIFIER_HMAC_KEY_ENV = "DATA_IDENTIFIER_HMAC_KEY"


def hash_identifier(
    value: Optional[str],
    *,
    purpose: str,
    secret: Optional[str] = None,
) -> Optional[str]:
    """Pseudonymize an identifier with a purpose-scoped keyed hash."""
    if value is None:
        return None

    key = secret or os.getenv(DATA_IDENTIFIER_HMAC_KEY_ENV)
    if not key:
        raise RuntimeError(f"{DATA_IDENTIFIER_HMAC_KEY_ENV} must be configured")

    message = f"{purpose}\0{value}".encode("utf-8")
    return hmac.new(key.encode("utf-8"), message, hashlib.sha256).hexdigest()


def hash_pii(doc: Optional[str], secret: Optional[str] = None) -> Optional[str]:
    """Pseudonymize a payer document using a dedicated HMAC context."""
    return hash_identifier(doc, purpose="payer_doc", secret=secret)


def apply_quality_and_lgpd(df: pl.DataFrame) -> tuple[pl.DataFrame, pl.DataFrame]:
    """Validate required fields, pseudonymize identifiers, and split valid/rejected rows."""
    required_columns = {
        "amount",
        "end_to_end_id",
        "event_date",
        "event_timestamp",
        "payer_doc",
        "source_system",
    }
    missing_columns = required_columns.difference(df.columns)
    if missing_columns:
        raise ValueError(f"Missing required columns: {sorted(missing_columns)}")

    valid_mask = (pl.col("amount") > 0) & pl.col("end_to_end_id").is_not_null()
    protected_df = (
        df.with_columns(
            pl.col("payer_doc")
            .map_elements(hash_pii, return_dtype=pl.Utf8)
            .alias("payer_doc_hash"),
            pl.col("end_to_end_id")
            .map_elements(
                lambda value: hash_identifier(value, purpose="end_to_end_id"),
                return_dtype=pl.Utf8,
            )
            .alias("end_to_end_id"),
        )
        .drop("payer_doc")
    )

    valid_df = (
        protected_df.filter(valid_mask)
        .sort(["event_timestamp", "amount", "payer_doc_hash"], maintain_order=True)
        .unique(
            subset=["end_to_end_id", "source_system", "event_date"],
            keep="last",
            maintain_order=True,
        )
    )
    dlq_df = protected_df.filter(~valid_mask).with_columns(
        pl.lit("CONTRACT_VIOLATION: invalid amount or null end_to_end_id").alias(
            "rejection_reason"
        )
    )
    return valid_df, dlq_df


def reconcile_ledgers(
    core_silver: pl.DataFrame, clearing_silver: pl.DataFrame
) -> pl.DataFrame:
    """Full-join pseudonymized transactions on ID and business event date."""
    joined = core_silver.join(
        clearing_silver,
        on=["end_to_end_id", "event_date"],
        how="full",
        coalesce=True,
        suffix="_clearing",
    )
    return (
        joined.with_columns(
            pl.col("amount").alias("core_amount"),
            pl.col("amount_clearing").alias("clearing_amount"),
            (
                pl.col("amount").fill_null(0.0)
                - pl.col("amount_clearing").fill_null(0.0)
            )
            .round(2)
            .alias("discrepancy_amount"),
            pl.when(pl.col("amount").is_null())
            .then(pl.lit("ORPHAN_CLEARING"))
            .when(pl.col("amount_clearing").is_null())
            .then(pl.lit("MISSING_IN_CLEARING"))
            .when(
                (pl.col("amount") - pl.col("amount_clearing")).abs() > 0.001
            )
            .then(pl.lit("AMOUNT_MISMATCH"))
            .otherwise(pl.lit("MATCHED"))
            .alias("reconciliation_status"),
        )
        .select(
            [
                "end_to_end_id",
                "event_date",
                "core_amount",
                "clearing_amount",
                "discrepancy_amount",
                "reconciliation_status",
            ]
        )
    )
