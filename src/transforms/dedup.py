from __future__ import annotations

from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.window import Window


def deduplicate_events(
        df: DataFrame,
        key_col: str = "event_id",
        order_col: str = "event_timestamp",
) -> DataFrame:
    """Deduplicate raw events using a window function and normalize Silver columns.

    Rules:
    - Drops rows where ``key_col`` or ``order_col`` is null.
    - Normalizes ``status`` (trimmed, lowercased; defaults to ``"unknown"`` when null/blank).
    - Casts ``order_col`` to ``timestamp`` and derives ``event_date`` (session timezone / UTC).
    - Keeps the latest record per ``key_col`` ordered by ``order_col`` desc,
      breaking ties deterministically by ``processed_at`` desc (when present).
    - Adds ``processed_at`` as a current timestamp audit column.
    """
    filtered = df.filter(F.col(key_col).isNotNull() & F.col(order_col).isNotNull())

    ts_col = F.col(order_col).cast("timestamp")
    filtered = filtered.withColumn(order_col, ts_col)

    if "status" in filtered.columns:
        normalized_status = F.lower(F.trim(F.col("status")))
        filtered = filtered.withColumn(
            "status",
            F.when(
                F.col("status").isNull() | (normalized_status == ""),
                F.lit("unknown"),
                ).otherwise(normalized_status),
        )
    else:
        filtered = filtered.withColumn("status", F.lit("unknown"))

    order_exprs = [F.col(order_col).desc()]
    if "processed_at" in filtered.columns:
        order_exprs.append(F.col("processed_at").cast("timestamp").desc())

    window_spec = Window.partitionBy(F.col(key_col)).orderBy(*order_exprs)

    deduped = (
        filtered.withColumn("_rn", F.row_number().over(window_spec))
        .filter(F.col("_rn") == 1)
        .drop("_rn")
        .withColumn("event_date", F.to_date(F.col(order_col)))
        .withColumn("processed_at", F.current_timestamp())
    )

    return deduped