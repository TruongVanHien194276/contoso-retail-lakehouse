"""Đọc Kafka vào Bronze, làm sạch và ghi Silver"""

import argparse
import json
from pathlib import Path

import yaml
from delta.tables import DeltaTable
from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql import types as T


def arguments():
    parser = argparse.ArgumentParser()

    parser.add_argument("--namespace", default="demo")
    parser.add_argument("--topic", default="contoso.sales")
    parser.add_argument("--mode", choices=["once", "live"], default="once")

    args = parser.parse_args()

    if not args.namespace.replace("_", "").isalnum():
        parser.error("namespace chỉ dùng chữ, số và dấu gạch dưới")

    return args


def upsert(frame, path, condition):
    # Chỉ thêm khóa mới, phát lại dữ liệu cũng không ghi trùng
    if not DeltaTable.isDeltaTable(frame.sparkSession, path):
        frame.limit(0).write.format("delta").save(path)

    (
        DeltaTable.forPath(frame.sparkSession, path)
        .alias("t")
        .merge(frame.alias("s"), condition)
        .whenNotMatchedInsertAll()
        .execute()
    )


def clean_batch(batch, batch_id, root, rules):
    if batch.isEmpty():
        return

    names = [
        "OrderKey",
        "LineNumber",
        "OrderDate",
        "DeliveryDate",
        "CustomerKey",
        "StoreKey",
        "ProductKey",
        "Quantity",
        "UnitPrice",
        "NetPrice",
        "UnitCost",
        "CurrencyCode",
        "ExchangeRate",
    ]

    schema = T.StructType(
        [T.StructField(name, T.StringType()) for name in names]
    )

    data = batch.withColumn("record", F.from_json("payload", schema))

    data = data.withColumn("parsed_json", F.get_json_object("payload", "$"))

    mapping = {
        "OrderKey": ("order_key", "bigint"),
        "LineNumber": ("line_number", "int"),
        "OrderDate": ("order_date", "date"),
        "DeliveryDate": ("delivery_date", "date"),
        "CustomerKey": ("customer_key", "bigint"),
        "StoreKey": ("store_key", "bigint"),
        "ProductKey": ("product_key", "bigint"),
        "Quantity": ("quantity", "int"),
        "UnitPrice": ("unit_price", "decimal(18,4)"),
        "NetPrice": ("net_price", "decimal(18,4)"),
        "UnitCost": ("unit_cost", "decimal(18,4)"),
    }

    # Sai kiểu trả về null để luật chất lượng bắt được
    for source, (target, dtype) in mapping.items():
        data = data.withColumn(
            target, F.expr(f"try_cast(record.{source} AS {dtype})")
        )

    data = data.withColumn("currency_code", F.col("record.CurrencyCode"))

    data = data.withColumn(
        "exchange_rate",
        F.expr("try_cast(record.ExchangeRate AS decimal(18,8))"),
    )

    # Một dòng có thể sai nhiều luật; null cũng tính là sai
    failures = [
        F.when(
            ~F.coalesce(F.expr(rule["valid_if"]), F.lit(False)),
            F.lit(rule["id"]),
        )
        for rule in rules
    ]

    data = data.withColumn(
        "rule_ids",
        F.filter(F.array(*failures), lambda value: value.isNotNull()),
    )

    data = data.drop("record").persist()

    try:
        # Mỗi bảng chống ghi trùng theo khóa riêng
        message_key = (
            "t.topic=s.topic AND t.partition=s.partition AND t.offset=s.offset"
        )

        upsert(data, root + "/silver/event_audit", message_key)

        upsert(
            data.filter(F.size("rule_ids") > 0),
            root + "/silver/quarantine",
            message_key,
        )

        good = data.filter(F.size("rule_ids") == 0)

        # Giữ một dòng mỗi khóa trước khi MERGE
        order = Window.partitionBy("order_key", "line_number").orderBy(
            "partition", "offset"
        )

        good = (
            good.withColumn("_rank", F.row_number().over(order))
            .filter("_rank=1")
            .drop("_rank")
        )

        upsert(
            good,
            root + "/silver/sales_lines",
            "t.order_key=s.order_key AND t.line_number=s.line_number",
        )

        print(
            json.dumps(
                {
                    "batch_id": batch_id,
                    "messages": data.count(),
                    "namespace": root,
                }
            ),
            flush=True,
        )
    finally:
        # Nhả bộ nhớ sau mỗi đợt xử lý
        data.unpersist()


def run():
    args = arguments()

    spark = SparkSession.builder.appName(
        f"contoso-{args.namespace}"
    ).getOrCreate()

    spark.sparkContext.setLogLevel("WARN")

    root = f"/data/lakehouse/{args.namespace}"

    checkpoint = f"/data/checkpoints/{args.namespace}"

    rules = yaml.safe_load(Path("/app/config/silver_rules.yml").read_text())[
        "rules"
    ]

    events = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", "redpanda:9092")
        .option("subscribe", args.topic)
        .option("startingOffsets", "earliest")
        .option("maxOffsetsPerTrigger", 5000)
        .option("includeHeaders", "true")
        .load()
        .selectExpr(
            "CAST(key AS STRING) AS kafka_key",
            "CAST(value AS STRING) AS payload",
            "topic",
            "partition",
            "offset",
            "headers",
            "timestamp AS kafka_ts",
        )
        .withColumn("ingested_at", F.current_timestamp())
    )

    writer = events.writeStream.format("delta").option(
        "checkpointLocation", checkpoint + "/bronze"
    )

    # once xử lý hết rồi thoát; live tiếp tục chờ dữ liệu mới
    trigger = (
        {"availableNow": True}
        if args.mode == "once"
        else {"processingTime": "5 seconds"}
    )

    bronze = writer.trigger(**trigger).start(root + "/bronze/sales_events")

    if args.mode == "once":
        bronze.awaitTermination()
    else:
        # Có bảng Bronze là khởi động Silver, không chờ Bronze dừng
        import time

        while not DeltaTable.isDeltaTable(
            spark, root + "/bronze/sales_events"
        ):
            if bronze.exception():
                raise bronze.exception()

            time.sleep(1)

    silver = (
        spark.readStream.format("delta")
        .load(root + "/bronze/sales_events")
        .writeStream.foreachBatch(
            lambda frame, ident: clean_batch(frame, ident, root, rules)
        )
        .option("checkpointLocation", checkpoint + "/silver")
        .trigger(**trigger)
        .start()
    )

    print(f"APPLICATION_ID={spark.sparkContext.applicationId}", flush=True)

    if args.mode == "once":
        silver.awaitTermination()
    else:
        spark.streams.awaitAnyTermination()

    spark.stop()


if __name__ == "__main__":
    run()
