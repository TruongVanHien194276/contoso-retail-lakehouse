"""Kiểm Kafka, Structured Streaming, Delta và Iceberg bằng dữ liệu nhỏ

Chạy qua DAG stack_check hoặc spark-submit
Kết quả thử nằm dưới /data/lakehouse/_stack_check, catalog iceberg._stack_check
và topic _stack_check
Mỗi lượt dựng lại bảng thử, message Kafka được cộng thêm"""

import os
import shutil

from pyspark.sql import SparkSession, functions as F

BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP", "redpanda:9092")
ROOT = "/data/lakehouse/_stack_check"
TOPIC = "_stack_check"


def check_kafka(spark):
    """Ghi 100 message bằng Spark rồi đọc lại để kiểm Kafka"""

    df = spark.range(100).select(
        F.col("id").cast("string").alias("key"),
        F.to_json(
            F.struct(F.col("id"), F.current_timestamp().alias("ts"))
        ).alias("value"),
    )

    df.write.format("kafka").option(
        "kafka.bootstrap.servers", BOOTSTRAP
    ).option("topic", TOPIC).save()

    return (
        spark.read.format("kafka")
        .option("kafka.bootstrap.servers", BOOTSTRAP)
        .option("subscribe", TOPIC)
        .option("startingOffsets", "earliest")
        .load()
        .count()
    )


def check_streaming(spark):
    """Đọc Kafka bằng Structured Streaming, ghi Delta và checkpoint"""

    q = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", BOOTSTRAP)
        .option("subscribe", TOPIC)
        .option("startingOffsets", "earliest")
        .load()
        .select(
            F.col("key").cast("string"),
            F.col("value").cast("string"),
            "partition",
            "offset",
        )
        .writeStream.format("delta")
        .option("checkpointLocation", f"{ROOT}/checkpoints/stream")
        .trigger(availableNow=True)
        .start(f"{ROOT}/stream_delta")
    )

    q.awaitTermination()

    return spark.read.format("delta").load(f"{ROOT}/stream_delta").count()


def check_delta(spark):
    """Tạo bảng Delta, MERGE rồi kiểm số dòng hiện tại và phiên bản cũ"""

    from delta.tables import DeltaTable

    path = f"{ROOT}/delta_table"

    spark.range(10).withColumn("v", F.lit("old")).write.format("delta").save(
        path
    )

    updates = spark.range(5, 15).withColumn("v", F.lit("new"))

    (
        DeltaTable.forPath(spark, path)
        .alias("t")
        .merge(updates.alias("u"), "t.id = u.id")
        .whenMatchedUpdateAll()
        .whenNotMatchedInsertAll()
        .execute()
    )

    now = spark.read.format("delta").load(path).count()

    v0 = spark.read.format("delta").option("versionAsOf", 0).load(path).count()

    hist = DeltaTable.forPath(spark, path).history().count()

    return now, v0, hist


def check_iceberg(spark):
    """Tạo bảng Iceberg, MERGE rồi kiểm số dòng và snapshot"""

    spark.sql("CREATE NAMESPACE IF NOT EXISTS iceberg._stack_check")

    spark.sql("DROP TABLE IF EXISTS iceberg._stack_check.t PURGE")

    spark.sql(
        "CREATE TABLE iceberg._stack_check.t "
        "(id BIGINT, v STRING) USING iceberg"
    )

    spark.sql(
        "INSERT INTO iceberg._stack_check.t SELECT id, 'old' FROM range(10)"
    )

    spark.range(5, 15).withColumn("v", F.lit("new")).createOrReplaceTempView(
        "u"
    )

    spark.sql(
        "MERGE INTO iceberg._stack_check.t t USING u ON t.id = u.id "
        "WHEN MATCHED THEN UPDATE SET * WHEN NOT MATCHED THEN INSERT *"
    )

    now = spark.table("iceberg._stack_check.t").count()

    snaps = spark.sql("SELECT * FROM iceberg._stack_check.t.snapshots").count()

    return now, snaps


def main():
    """Chạy các phép kiểm tra, dừng và báo lỗi nếu kết quả sai"""

    shutil.rmtree(ROOT, ignore_errors=True)

    spark = SparkSession.builder.getOrCreate()

    print(
        f"[ok] spark {spark.version}, master {spark.sparkContext.master}, "
        f"default parallelism {spark.sparkContext.defaultParallelism}"
    )

    n = check_kafka(spark)

    assert n >= 100, n

    print(f"[ok] kafka batch write + read: {n} messages in topic {TOPIC}")

    n = check_streaming(spark)

    assert n >= 100, n

    print(
        f"[ok] structured streaming kafka -> delta with checkpoint: {n} rows"
    )

    now, v0, hist = check_delta(spark)

    assert (now, v0) == (15, 10), (now, v0)

    print(
        f"[ok] delta MERGE: {now} rows now, {v0} at version 0, "
        f"{hist} history entries"
    )

    now, snaps = check_iceberg(spark)

    assert now == 15, now

    print(f"[ok] iceberg MERGE: {now} rows now, {snaps} snapshots")

    print("STACK OK")

    spark.stop()


if __name__ == "__main__":
    main()
