from __future__ import annotations

from datetime import datetime, timezone

from pyspark.sql import SparkSession
from pyspark.sql import types as T

from src.transforms.dedup import deduplicate_events


def _event_schema() -> T.StructType:
    return T.StructType(
        [
            T.StructField("event_id", T.StringType(), nullable=True),
            T.StructField("event_timestamp", T.TimestampType(), nullable=True),
            T.StructField("status", T.StringType(), nullable=True),
            T.StructField("amount", T.DoubleType(), nullable=True),
        ]
    )


def test_deduplicate_events_keeps_latest_and_normalizes(spark: SparkSession) -> None:
    rows = [
        (
            "evt-1",
            datetime(2026, 12, 10, 10, 0, 0, tzinfo=timezone.utc),
            " PENDING ",
            100.0,
        ),
        (
            "evt-1",
            datetime(2026, 12, 10, 12, 30, 0, tzinfo=timezone.utc),
            "Completed",
            100.0,
        ),
        (
            "evt-2",
            datetime(2026, 12, 11, 23, 59, 0, tzinfo=timezone.utc),
            None,
            250.0,
        ),
    ]
    df = spark.createDataFrame(rows, schema=_event_schema())

    result = deduplicate_events(df)
    collected = {row["event_id"]: row for row in result.collect()}

    assert set(collected.keys()) == {"evt-1", "evt-2"}
    assert collected["evt-1"]["status"] == "completed"
    assert str(collected["evt-1"]["event_date"]) == "2026-12-10"
    assert collected["evt-2"]["status"] == "unknown"
    assert str(collected["evt-2"]["event_date"]) == "2026-12-11"
    assert collected["evt-2"]["processed_at"] is not None


def test_deduplicate_events_drops_null_keys_and_timestamps(spark: SparkSession) -> None:
    rows = [
        (None, datetime(2026, 12, 10, 10, 0, 0, tzinfo=timezone.utc), "ok", 10.0),
        ("evt-null-ts", None, "ok", 20.0),
        ("evt-valid", datetime(2026, 12, 10, 10, 0, 0, tzinfo=timezone.utc), "  ", 30.0),
    ]
    df = spark.createDataFrame(rows, schema=_event_schema())

    result = deduplicate_events(df).collect()

    assert len(result) == 1
    assert result[0]["event_id"] == "evt-valid"
    assert result[0]["status"] == "unknown"


def test_deduplicate_events_writes_and_reads_delta_table(
        spark: SparkSession, tmp_path
) -> None:
    rows = [
        ("evt-1", datetime(2026, 12, 12, 8, 0, 0, tzinfo=timezone.utc), "CREATED", 50.0),
        ("evt-1", datetime(2026, 12, 12, 9, 0, 0, tzinfo=timezone.utc), "PAID", 50.0),
    ]
    df = spark.createDataFrame(rows, schema=_event_schema())
    deduped = deduplicate_events(df)

    delta_path = str(tmp_path / "silver_events_delta")
    deduped.write.format("delta").mode("overwrite").partitionBy("event_date").save(delta_path)

    loaded = spark.read.format("delta").load(delta_path).collect()
    assert len(loaded) == 1
    assert loaded[0]["event_id"] == "evt-1"
    assert loaded[0]["status"] == "paid"