import polars as pl
import uuid
import random
from datetime import datetime, timezone

def generate_banking_datasets(n_records: int = 100_000, seed: int = 42):
    random.seed(seed)
    today = datetime.now(timezone.utc).strftime("%Y-%m-%d")

    e2e_ids = [f"E00000000{today.replace('-', '')}{i:010d}" for i in range(n_records)]
    rails = [random.choice(["PIX", "PIX", "PIX", "TED"]) for _ in range(n_records)]
    amounts = [round(random.uniform(10.0, 15000.0), 2) for _ in range(n_records)]
    cpfs = [f"{random.randint(10000000000, 99999999999)}" for _ in range(n_records)]
    timestamps = [f"{today}T{random.randint(0,23):02d}:{random.randint(0,59):02d}:00Z" for _ in range(n_records)]

    core_df = pl.DataFrame({
        "ingestion_id": [str(uuid.uuid4()) for _ in range(n_records)],
        "end_to_end_id": e2e_ids,
        "event_date": [today] * n_records,
        "payment_rail": rails,
        "amount": amounts,
        "payer_doc": cpfs,
        "event_timestamp": timestamps,
        "source_system": ["CORE_BANKING"] * n_records
    })

    # Injeta 50 registros corrompidos para testar a Dead Letter Queue (DLQ)
    corrupted_df = core_df.head(50).with_columns([
        pl.Series("ingestion_id", [str(uuid.uuid4()) for _ in range(50)]),
        pl.Series("end_to_end_id", [f"ERR_{i}" for i in range(50)]),
        pl.lit(-99.90).alias("amount")
    ])
    core_full = pl.concat([core_df, corrupted_df])

    # Camara de Liquidacao proporcional ao lote (para 100k: 99.950 linhas, 150 divergencias, 50 faltantes)
    missing_count = min(50, n_records // 2) if n_records < 100 else 50
    clearing_count = max(0, n_records - missing_count)
    mismatch_count = min(150, max(0, clearing_count - missing_count))

    clearing_df = core_df.head(clearing_count).with_columns([
        pl.Series("ingestion_id", [str(uuid.uuid4()) for _ in range(clearing_count)]),
        pl.lit("BACEN_SPI").alias("source_system")
    ])

    mismatch_amounts = [
        round(a + 0.05, 2) if idx < mismatch_count else a
        for idx, a in enumerate(clearing_df["amount"].to_list())
    ]
    clearing_df = clearing_df.with_columns(pl.Series("amount", mismatch_amounts))

    return core_full, clearing_df
