import os
import shutil

import pytest

pyspark = pytest.importorskip("pyspark")

from cdc_bench import batch_merge  # noqa: E402

# CI sets REQUIRE_SPARK_TESTS so a missing Java fails instead of skipping.
if shutil.which("java") is None and not os.environ.get("REQUIRE_SPARK_TESTS"):
    pytest.skip("Spark tests need Java", allow_module_level=True)


@pytest.fixture(scope="module")
def spark():
    from pyspark.sql import SparkSession

    session = (
        SparkSession.builder.master("local[1]")
        .appName("batch-merge-tests")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.shuffle.partitions", "1")
        .getOrCreate()
    )
    yield session
    session.stop()


LANDING = "s3://lake/dms-landing/demo/orders/"
COLUMNS = ["id", "status", "Op", "_dms_ts", "_file", "_pos"]


def latest(spark, rows):
    df = spark.createDataFrame(rows, COLUMNS)
    return {r["id"]: (r["status"], r["Op"]) for r in batch_merge.latest_changes(df).collect()}


def test_the_last_change_per_key_wins(spark):
    rows = [
        (
            "a",
            "created",
            "I",
            "2026-11-22 10:00:00.000000",
            LANDING + "20261122-100000000.parquet",
            0,
        ),
        (
            "a",
            "shipped",
            "U",
            "2026-11-22 10:05:00.000000",
            LANDING + "20261122-100500000.parquet",
            1,
        ),
        (
            "b",
            "created",
            "I",
            "2026-11-22 10:00:00.000000",
            LANDING + "20261122-100000000.parquet",
            2,
        ),
        (
            "b",
            "created",
            "D",
            "2026-11-22 10:06:00.000000",
            LANDING + "20261122-100600000.parquet",
            3,
        ),
    ]

    assert latest(spark, rows) == {"a": ("shipped", "U"), "b": ("created", "D")}


def test_changes_in_one_transaction_keep_their_order_in_the_file(spark):
    ts = "2026-11-22 10:00:00.000000"
    file = LANDING + "20261122-100000000.parquet"
    rows = [
        ("a", "created", "I", ts, file, 10),
        ("a", "paid", "U", ts, file, 11),
        ("a", "shipped", "U", ts, file, 12),
    ]

    assert latest(spark, rows) == {"a": ("shipped", "U")}


def test_changes_made_during_the_full_load_win_over_the_load(spark):
    # Committed while the full load ran, so its timestamp is older than the load row's.
    rows = [
        ("a", "created", "I", "2026-11-22 10:00:05.000000", LANDING + "LOAD00000001.parquet", 0),
        ("a", "paid", "U", "2026-11-22 10:00:01.000000", LANDING + "20261122-100010000.parquet", 1),
    ]

    assert latest(spark, rows) == {"a": ("paid", "U")}


def test_insert_after_delete_brings_the_row_back(spark):
    rows = [
        (
            "a",
            "created",
            "D",
            "2026-11-22 10:00:00.000000",
            LANDING + "20261122-100000000.parquet",
            0,
        ),
        (
            "a",
            "created",
            "I",
            "2026-11-22 10:01:00.000000",
            LANDING + "20261122-100100000.parquet",
            1,
        ),
    ]

    assert latest(spark, rows) == {"a": ("created", "I")}


def test_each_run_streams_only_the_new_files_in_order(spark, tmp_path):
    # The same stream as merge_table, up to the MERGE (which needs Iceberg and Glue).
    landing, checkpoint = tmp_path / "orders", tmp_path / "checkpoint"
    columns = ["Op", "_dms_ts", "id", "status"]
    seen = []

    def land(name, rows):
        staged = tmp_path / f"staged-{name}"
        spark.createDataFrame(rows, columns).coalesce(1).write.parquet(str(staged))
        landing.mkdir(exist_ok=True)
        shutil.copy(next(staged.glob("*.parquet")), landing / name)

    def run():
        def collect(batch, _):
            latest = batch_merge.latest_changes(batch_merge.with_position(batch))
            seen.append({r["id"]: (r["status"], r["Op"]) for r in latest.collect()})

        schema = spark.read.parquet(str(landing)).schema
        query = (
            batch_merge.read_changes(spark, str(landing), schema)
            .writeStream.foreachBatch(collect)
            .option("checkpointLocation", str(checkpoint))
            .trigger(availableNow=True)
            .start()
        )
        query.awaitTermination()

    ts = "2026-11-22 10:00:00.000000"
    land("LOAD00000001.parquet", [("I", ts, "a", "created"), ("I", ts, "b", "created")])
    land("20261122-100000000.parquet", [("U", ts, "a", "paid"), ("U", ts, "a", "shipped")])
    run()
    land("20261122-100500000.parquet", [("D", "2026-11-22 10:05:00.000000", "b", "created")])
    run()

    assert seen == [{"a": ("shipped", "U"), "b": ("created", "I")}, {"b": ("created", "D")}]


def test_merge_statement():
    sql = batch_merge.merge_statement("glue_catalog.s.orders", "changes", ["id", "status"])

    assert sql == (
        "MERGE INTO glue_catalog.s.orders t USING changes s ON t.`id` = s.`id` "
        "WHEN MATCHED AND s.Op = 'D' THEN DELETE "
        "WHEN MATCHED THEN UPDATE SET t.`status` = s.`status` "
        "WHEN NOT MATCHED AND s.Op <> 'D' THEN INSERT (`id`, `status`) VALUES (s.`id`, s.`status`)"
    )
