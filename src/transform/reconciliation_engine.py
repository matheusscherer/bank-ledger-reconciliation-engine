import hashlib
import polars as pl

SALT = "BANK_LGPD_SECRET_SALT_2026"

def hash_pii(doc: str) -> str:
    return hashlib.sha256(f"{SALT}:{doc}".encode("utf-8")).hexdigest()

def apply_quality_and_lgpd(df: pl.DataFrame):
    valid_mask = (pl.col("amount") > 0) & (pl.col("end_to_end_id").is_not_null())

    valid_df = df.filter(valid_mask).unique(subset=["end_to_end_id", "source_system"]).with_columns([
        pl.col("payer_doc").map_elements(hash_pii, return_dtype=pl.Utf8).alias("payer_doc_hash")
    ]).drop("payer_doc")

    dlq_df = df.filter(~valid_mask).with_columns([
        pl.lit("CONTRACT_VIOLATION: invalid amount or null end_to_end_id").alias("rejection_reason")
    ])

    return valid_df, dlq_df

def reconcile_ledgers(core_silver: pl.DataFrame, clearing_silver: pl.DataFrame) -> pl.DataFrame:
    joined = core_silver.join(
        clearing_silver,
        on="end_to_end_id",
        how="full",
        coalesce=True,
        suffix="_clearing"
    )

    result = joined.with_columns([
        pl.col("amount").alias("core_amount"),
        pl.col("amount_clearing").alias("clearing_amount"),
        (pl.col("amount").fill_null(0.0) - pl.col("amount_clearing").fill_null(0.0)).round(2).alias("discrepancy_amount"),
        pl.when(pl.col("amount").is_null()).then(pl.lit("ORPHAN_CLEARING"))
          .when(pl.col("amount_clearing").is_null()).then(pl.lit("MISSING_IN_CLEARING"))
          .when((pl.col("amount") - pl.col("amount_clearing")).abs() > 0.001).then(pl.lit("AMOUNT_MISMATCH"))
          .otherwise(pl.lit("MATCHED"))
          .alias("reconciliation_status")
    ]).select([
        "end_to_end_id",
        "event_date",
        "core_amount",
        "clearing_amount",
        "discrepancy_amount",
        "reconciliation_status"
    ])

    return result
