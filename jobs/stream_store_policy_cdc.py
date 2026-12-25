"""Đọc CDC từ Kafka, giữ bản gốc trong Delta và cập nhật Iceberg"""

import argparse
import datetime as dt
import json
import os
import uuid
from pathlib import Path

from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql import types as T


TABLE = "iceberg.cdc.store_delivery_policy_current"
ROOT = "/data/lakehouse/ops"
TOPIC = "contoso_ops.public.store_delivery_policy"


def parse_events(frame):
    row = T.StructType(
        [
            T.StructField("store_id", T.LongType()),
            T.StructField("sla_days", T.IntegerType()),
            T.StructField("updated_at", T.StringType()),
            T.StructField("sla_note", T.StringType()),
        ]
    )

    schema = T.StructType(
        [
            T.StructField("before", row),
            T.StructField("after", row),
            T.StructField("op", T.StringType()),
            T.StructField(
                "source", T.StructType([T.StructField("lsn", T.LongType())])
            ),
        ]
    )

    data = frame.filter("payload IS NOT NULL").withColumn(
        "event", F.from_json("payload", schema)
    )

    return data.selectExpr(
        "coalesce(event.after.store_id,event.before.store_id) store_id",
        "coalesce(event.after.sla_days,event.before.sla_days) sla_days",
        "coalesce(event.after.updated_at,event.before.updated_at) updated_at",
        "coalesce(event.after.sla_note,event.before.sla_note) sla_note",
        "event.op event_op",
        "event.source.lsn source_lsn",
        "event.op='d' is_deleted",
        "partition kafka_partition",
        "offset kafka_offset",
        "kafka_ts",
    )


def merge_policy(spark, frame):
    if frame.isEmpty():
        return

    # foreachBatch dùng session riêng, view và MERGE phải cùng session
    spark = frame.sparkSession

    assert frame.select("partition").distinct().count() == 1

    changes = parse_events(frame)
    invalid = changes.filter(
        "store_id IS NULL OR event_op IS NULL "
        "OR event_op NOT IN ('r','c','u','d')"
    )

    assert invalid.count() == 0, "CDC không đúng lược đồ"

    if changes.isEmpty():
        return

    has_note = "sla_note" in spark.table(TABLE).columns
    needs_note = changes.filter("sla_note IS NOT NULL").limit(1).count() > 0

    if needs_note and not has_note:
        spark.sql(f"ALTER TABLE {TABLE} ADD COLUMN sla_note STRING")
        has_note = True

    fields = [
        "store_id",
        "sla_days",
        "updated_at",
        "event_op",
        "source_lsn",
        "is_deleted",
        "kafka_partition",
        "kafka_offset",
    ]

    if has_note:
        fields.append("sla_note")

    order = Window.partitionBy("store_id").orderBy(F.desc("kafka_offset"))
    latest = (
        changes.withColumn("rank", F.row_number().over(order))
        .filter("rank=1")
        .select(*fields)
    )
    latest.createOrReplaceTempView("policy_changes")

    assignments = ", ".join(f"t.{name}=s.{name}" for name in fields)
    columns = ", ".join(fields)
    values = ", ".join(f"s.{name}" for name in fields)

    # Giữ dòng đã xóa cùng offset để sự kiện cũ không làm sống lại policy
    spark.sql(f"""
        MERGE INTO {TABLE} t USING policy_changes s
        ON t.store_id=s.store_id
        WHEN MATCHED AND s.kafka_offset>t.kafka_offset
            THEN UPDATE SET {assignments}
        WHEN NOT MATCHED THEN INSERT ({columns}) VALUES ({values})
    """)


def stream(spark):
    spark.sql("CREATE NAMESPACE IF NOT EXISTS iceberg.cdc")
    spark.sql(f"""
        CREATE TABLE IF NOT EXISTS {TABLE} (
            store_id BIGINT, sla_days INT, updated_at STRING,
            event_op STRING, source_lsn BIGINT, is_deleted BOOLEAN,
            kafka_partition INT, kafka_offset BIGINT
        ) USING iceberg TBLPROPERTIES ('format-version'='2')
    """)

    events = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", "kafka-cdc:9092")
        .option("subscribe", TOPIC)
        .option("startingOffsets", "earliest")
        .load()
        .selectExpr(
            "CAST(value AS STRING) payload",
            "topic",
            "partition",
            "offset",
            "timestamp kafka_ts",
        )
        .withColumn("ingested_at", F.current_timestamp())
    )

    bronze = (
        events.writeStream.format("delta")
        .option("checkpointLocation", "/data/checkpoints/ops/kafka_to_bronze")
        .trigger(availableNow=True)
        .start(f"{ROOT}/bronze/store_policy_events")
    )
    bronze.awaitTermination()

    current = (
        spark.readStream.format("delta")
        .load(f"{ROOT}/bronze/store_policy_events")
        .writeStream.foreachBatch(lambda frame, _: merge_policy(spark, frame))
        .option(
            "checkpointLocation", "/data/checkpoints/ops/bronze_to_iceberg"
        )
        .trigger(availableNow=True)
        .start()
    )
    current.awaitTermination()


def report(spark, before_snapshot):
    # Callback đã commit qua session khác, đọc lại metadata mới nhất
    spark.catalog.refreshTable(TABLE)

    current = spark.table(TABLE)
    bronze = spark.read.format("delta").load(
        f"{ROOT}/bronze/store_policy_events"
    )
    events = parse_events(bronze)
    snapshots = spark.sql(
        f"SELECT snapshot_id, committed_at, operation FROM {TABLE}.snapshots "
        "ORDER BY committed_at"
    )

    assert current.count() == current.select("store_id").distinct().count()

    result = {
        "application_id": spark.sparkContext.applicationId,
        "bronze_messages": bronze.count(),
        "tombstones": bronze.filter("payload IS NULL").count(),
        "operations": {
            row.event_op: row["count"]
            for row in events.groupBy("event_op").count().collect()
        },
        "current": [
            row.asDict() for row in current.orderBy("store_id").collect()
        ],
        "snapshots": [row.asDict() for row in snapshots.collect()],
        "columns": current.columns,
    }

    if before_snapshot is not None:
        old = spark.sql(
            f"SELECT * FROM {TABLE} VERSION AS OF {before_snapshot}"
        )
        result["time_travel"] = {
            "snapshot_id": before_snapshot,
            "store_10_sla": old.filter("store_id=10").first().sla_days,
            "store_20_active": old.filter(
                "store_id=20 AND NOT is_deleted"
            ).count(),
        }

        assert result["time_travel"]["store_10_sla"] == 2
        assert result["time_travel"]["store_20_active"] == 1
        assert current.filter("store_id=10 AND sla_days=1").count() == 1
        assert current.filter("store_id=20 AND is_deleted").count() == 1

    folder = Path("/artifacts/evidence")
    folder.mkdir(parents=True, exist_ok=True)
    (folder / "cdc.json").write_text(json.dumps(result, indent=2, default=str))

    print(json.dumps(result, indent=2, default=str), flush=True)


def export(spark):
    spark.catalog.refreshTable(TABLE)

    run_id = uuid.uuid4().hex
    folder = Path("/data/exports/ops")
    destination = folder / run_id
    current = spark.table(TABLE)

    if "sla_note" not in current.columns:
        current = current.withColumn("sla_note", F.lit(None).cast("string"))

    bronze = spark.read.format("delta").load(
        f"{ROOT}/bronze/store_policy_events"
    )
    tables = {
        "current_policy": current,
        "policy_events": parse_events(bronze),
        "policy_snapshots": spark.sql(
            "SELECT snapshot_id, committed_at, operation "
            f"FROM {TABLE}.snapshots"
        ),
    }
    manifest = {
        "run_id": run_id,
        "namespace": "ops",
        "generated_at": dt.datetime.now(dt.timezone.utc).isoformat(),
        "tables": {},
    }

    for name, frame in tables.items():
        frame.coalesce(1).write.parquet(str(destination / name))
        manifest["tables"][name] = f"{run_id}/{name}"

    temporary = folder / f"manifest-{run_id}.tmp"
    temporary.write_text(json.dumps(manifest, indent=2))
    os.replace(temporary, folder / "manifest.json")


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument(
        "--step",
        choices=["all", "stream", "verify", "export", "reapply"],
        default="all",
    )
    parser.add_argument("--before-snapshot", type=int)
    args = parser.parse_args()

    spark = SparkSession.builder.appName("contoso-policy-cdc").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")

    try:
        if args.step in ["all", "stream"]:
            stream(spark)

        if args.step == "reapply":
            bronze = spark.read.format("delta").load(
                f"{ROOT}/bronze/store_policy_events"
            )
            merge_policy(spark, bronze)

        if args.step in ["all", "verify", "reapply"]:
            report(spark, args.before_snapshot)

        if args.step in ["all", "export"]:
            export(spark)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
