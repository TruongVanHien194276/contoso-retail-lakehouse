"""Nạp dimension, dựng Gold, kiểm kết quả và xuất Parquet"""

import argparse
import datetime as dt
import json
import os
import uuid
from pathlib import Path

from delta.tables import DeltaTable
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from star_model import publish_star


def arguments():
    parser = argparse.ArgumentParser()

    parser.add_argument("--namespace", default="core")
    parser.add_argument(
        "--step",
        choices=["dimensions", "gold", "verify", "export", "all"],
        default="all",
    )
    parser.add_argument("--business-date")

    args = parser.parse_args()

    if not args.namespace.replace("_", "").isalnum():
        parser.error("Tên vùng dữ liệu chỉ dùng chữ, số và dấu gạch dưới")

    if args.business_date:
        dt.date.fromisoformat(args.business_date)

    return args


def write_delta(frame, path):
    frame.coalesce(1).write.format("delta").mode("overwrite").option(
        "overwriteSchema", "true"
    ).save(path)


def merge_dimension(frame, path, key):
    assert frame.count() == frame.select(key).distinct().count(), key

    if not DeltaTable.isDeltaTable(frame.sparkSession, path):
        write_delta(frame, path)

        return

    (
        DeltaTable.forPath(frame.sparkSession, path)
        .alias("t")
        .merge(frame.alias("s"), f"t.{key}=s.{key}")
        .whenMatchedUpdateAll()
        .whenNotMatchedInsertAll()
        .execute()
    )


def load_dimensions(spark, root):
    specs = {
        "product": (
            "ProductKey",
            "product_id",
            [
                "ProductName product_name",
                "CategoryName category",
                "Brand brand",
            ],
        ),
        "store": (
            "StoreKey",
            "store_id",
            ["Description store_name", "CountryName store_country"],
        ),
        "customer": (
            "CustomerKey",
            "customer_id",
            ["CountryFull customer_country"],
        ),
    }

    for name, (source_key, target_key, attributes) in specs.items():
        raw = spark.read.option("header", True).csv(f"/data/raw/D/{name}.csv")

        write_delta(raw, f"{root}/bronze/{name}")

        clean = raw.selectExpr(
            f"cast({source_key} as bigint) {target_key}", *attributes
        )

        assert clean.filter(F.col(target_key).isNull()).count() == 0

        # Khóa do pipeline sinh, ổn định qua các lần nạp lại
        clean = clean.withColumn(
            f"{name}_key",
            F.xxhash64(F.lit(name), target_key).bitwiseAND(
                9223372036854775807
            ),
        )

        unknown = {
            field: (-1 if field.endswith(("_key", "_id")) else "Unknown")
            for field in clean.columns
        }

        clean = clean.unionByName(
            spark.createDataFrame([unknown], clean.schema)
        )

        if name == "store":
            clean = clean.withColumn(
                "channel",
                F.when(F.col("store_id") == 999999, "Online")
                .when(F.col("store_id") == -1, "Unknown")
                .otherwise("Store"),
            )

        merge_dimension(clean, f"{root}/silver/dim_{name}", target_key)

        merge_dimension(clean, f"{root}/gold/dim_{name}", target_key)

    dates = (
        spark.sql("""
        SELECT explode(sequence(
            date'2023-01-01', date'2026-12-31', interval 1 day
        )) calendar_date
    """)
        .withColumn(
            "date_key", F.date_format("calendar_date", "yyyyMMdd").cast("int")
        )
        .withColumn("year", F.year("calendar_date"))
        .withColumn("month", F.month("calendar_date"))
    )

    dates = dates.unionByName(
        spark.createDataFrame(
            [(dt.date(1900, 1, 1), -1, 1900, 1)], dates.schema
        )
    )

    merge_dimension(dates, f"{root}/gold/dim_date", "date_key")

    fx = spark.read.option("header", True).csv(
        "/data/raw/D/currencyexchange.csv"
    )

    write_delta(fx, f"{root}/bronze/currencyexchange")

    fx = fx.filter(F.col("FromCurrency") == "USD").selectExpr(
        "cast(Date as date) business_date",
        "ToCurrency currency_code",
        "cast(Exchange as decimal(18,8)) fx_usd_to_local",
    )

    assert (
        fx.filter("fx_usd_to_local IS NULL OR fx_usd_to_local<=0").count() == 0
    )

    assert (
        fx.count()
        == fx.select("business_date", "currency_code").distinct().count()
    )

    write_delta(fx, f"{root}/silver/fx_daily")


def build_gold(spark, root, business_date):
    sales = (
        spark.read.format("delta")
        .load(f"{root}/silver/sales_lines")
        .drop("payload", "headers", "parsed_json", "rule_ids")
    )

    if business_date:
        sales = sales.filter(F.col("order_date") == business_date)

    expected = sales.count()

    if expected == 0:
        raise ValueError("Ngày được chọn chưa có dòng Silver")

    fact = sales

    for name in ["product", "store", "customer"]:
        dim = spark.read.format("delta").load(f"{root}/gold/dim_{name}")

        natural = f"{name}_id"

        foreign = f"{name}_key"

        # Giữ mã gốc để đối soát, join bằng mã rồi lấy khóa thay thế
        fact = (
            fact.withColumnRenamed(foreign, natural)
            .join(F.broadcast(dim), natural, "left")
            .fillna({foreign: -1})
        )

    fx = spark.read.format("delta").load(f"{root}/silver/fx_daily")

    fact = fact.withColumnRenamed("order_date", "business_date").join(
        F.broadcast(fx), ["business_date", "currency_code"], "left"
    )

    fact = (
        fact.withColumn(
            "order_date_key",
            F.date_format("business_date", "yyyyMMdd").cast("int"),
        )
        .withColumn(
            "delivery_date_key",
            F.date_format("delivery_date", "yyyyMMdd").cast("int"),
        )
        .withColumn("lead_days", F.datediff("delivery_date", "business_date"))
        .withColumn("revenue_usd", F.col("quantity") * F.col("net_price"))
        .withColumn("cost_usd", F.col("quantity") * F.col("unit_cost"))
        .withColumn(
            "gross_profit_usd", F.col("revenue_usd") - F.col("cost_usd")
        )
        .withColumn(
            "revenue_local",
            F.col("revenue_usd") * F.col("fx_usd_to_local"),
        )
        .withColumn(
            "revenue_usd_from_local",
            F.col("revenue_local") / F.col("fx_usd_to_local"),
        )
        .withColumn(
            "fx_valid",
            F.col("fx_usd_to_local").isNotNull()
            & (
                F.abs(F.col("fx_usd_to_local") - F.col("exchange_rate"))
                < F.lit(0.000001)
            ),
        )
    ).persist()

    assert fact.count() == expected, "Join làm đổi số dòng fact"

    target = f"{root}/gold/fact_sales_line"

    if business_date and DeltaTable.isDeltaTable(spark, target):
        # Chỉ thay ngày được yêu cầu, giữ các ngày đã nạp trước đó
        fact.coalesce(1).write.format("delta").mode("overwrite").option(
            "replaceWhere", f"business_date = '{business_date}'"
        ).save(target)
    else:
        write_delta(fact, target)

    fact.unpersist()

    full = spark.read.format("delta").load(target)

    # Fact sao dùng khóa thay thế, bản rộng phục vụ app đọc nhanh
    publish_star(full, root)

    full.createOrReplaceTempView("fact")

    for table, group in {
        "daily_store_sales": ("business_date, store_key, store_name, channel"),
        "daily_category_sales": "business_date, category, channel",
    }.items():
        metric = spark.sql(f"""
            SELECT {group}, count(*) line_count,
                   sum(quantity) quantity,
                   sum(revenue_usd) revenue_usd,
                   sum(gross_profit_usd) gross_profit_usd,
                   sum(gross_profit_usd) /
                     nullif(sum(revenue_usd),0) gross_margin
            FROM fact GROUP BY {group}
        """)

        write_delta(metric, f"{root}/gold/{table}")

    delivery = spark.sql("""
        SELECT business_date, channel, count(*) line_count,
               percentile_approx(lead_days, 0.5) p50_days,
               percentile_approx(lead_days, 0.9) p90_days
        FROM fact GROUP BY business_date, channel
    """)

    write_delta(delivery, f"{root}/gold/daily_channel_delivery")


def verify(spark, root, namespace):
    fact = spark.read.format("delta").load(f"{root}/gold/fact_sales_line")

    source = spark.read.format("delta").load(f"{root}/silver/sales_lines")

    days = fact.select("business_date").distinct()

    source = source.join(
        days, source.order_date == days.business_date, "left_semi"
    )

    keys = ["order_key", "line_number"]

    assert fact.count() == fact.select(*keys).distinct().count()

    assert source.select(*keys).subtract(fact.select(*keys)).count() == 0

    assert fact.select(*keys).subtract(source.select(*keys)).count() == 0

    missing = fact.filter(
        "product_key=-1 OR store_key=-1 OR customer_key=-1"
    ).count()

    assert missing == 0

    # Cùng một dim_date được dùng riêng cho ngày đặt và ngày giao
    dates = spark.read.format("delta").load(f"{root}/gold/dim_date")

    for role in ["order_date_key", "delivery_date_key"]:
        unmatched = fact.join(
            dates, fact[role] == dates.date_key, "left_anti"
        ).count()

        assert unmatched == 0, role

    assert fact.filter("NOT fx_valid OR fx_valid IS NULL").count() == 0

    difference = (
        fact.select(
            F.max(
                F.abs(F.col("revenue_usd") - F.col("revenue_usd_from_local"))
            ).alias("error")
        )
        .first()
        .error
    )

    assert difference < 0.00001

    totals = (
        fact.agg(
            F.count("*").alias("rows"),
            F.sum("quantity").alias("quantity"),
            F.sum("revenue_usd").alias("revenue_usd"),
            F.sum("gross_profit_usd").alias("gross_profit_usd"),
        )
        .first()
        .asDict()
    )

    for table in ["daily_store_sales", "daily_category_sales"]:
        value = (
            spark.read.format("delta")
            .load(f"{root}/gold/{table}")
            .agg(F.sum("revenue_usd"))
            .first()[0]
        )

        assert abs(value - totals["revenue_usd"]) < 0.00001

    table = DeltaTable.forPath(spark, f"{root}/gold/fact_sales_line")

    version = table.history(1).first().version

    old_count = (
        spark.read.format("delta")
        .option("versionAsOf", 0)
        .load(f"{root}/gold/fact_sales_line")
        .count()
    )

    assert old_count > 0

    dimension_counts = {}

    for name in ["product", "store", "customer", "date"]:
        dimension = spark.read.format("delta").load(f"{root}/gold/dim_{name}")

        size = dimension.agg(
            F.count("*").alias("rows"),
            F.countDistinct(f"{name}_key").alias("keys"),
        ).first()

        assert size.rows == size.keys, f"Trùng khóa dim_{name}"

        dimension_counts[name] = size.rows

    totals.update(
        {
            "namespace": namespace,
            "unknown_foreign_keys": missing,
            "fx_max_roundtrip_error": str(difference),
            "delta_version": version,
            "time_travel_rows": old_count,
            "time_travel_version": 0,
            "application_id": spark.sparkContext.applicationId,
            "dimension_counts": dimension_counts,
        }
    )

    folder = Path("/artifacts/evidence")

    folder.mkdir(parents=True, exist_ok=True)

    (folder / f"gold_{namespace}.json").write_text(
        json.dumps(totals, indent=2, default=str)
    )

    print(json.dumps(totals, indent=2, default=str), flush=True)


def export(spark, root, namespace):
    run_id = uuid.uuid4().hex

    folder = Path(f"/data/exports/{namespace}")

    snapshot = folder / run_id

    tables = [
        "fact_sales_line",
        "daily_store_sales",
        "daily_category_sales",
        "daily_channel_delivery",
    ]

    manifest = {
        "run_id": run_id,
        "namespace": namespace,
        "generated_at": dt.datetime.now(dt.timezone.utc).isoformat(),
        "application_id": spark.sparkContext.applicationId,
        "tables": {},
        "delta_versions": {},
    }

    for name in tables:
        source = f"{root}/gold/{name}"

        version = DeltaTable.forPath(spark, source).history(1).first().version

        data = (
            spark.read.format("delta")
            .option("versionAsOf", version)
            .load(source)
        )

        target = snapshot / name

        data.coalesce(1).write.mode("error").parquet(str(target))

        manifest["tables"][name] = str(target.relative_to(folder))
        manifest["delta_versions"][name] = version

        if name == "fact_sales_line":
            period = data.agg(
                F.min("business_date").alias("first"),
                F.max("business_date").alias("last"),
                F.count("*").alias("rows"),
            ).first()

            manifest["source_period"] = {
                "from": str(period.first),
                "to": str(period.last),
            }
            manifest["fact_rows"] = period.rows

    for name in ["event_audit", "quarantine"]:
        data = spark.read.format("delta").load(f"{root}/silver/{name}")

        data.select("topic", "partition", "offset", "rule_ids").coalesce(
            1
        ).write.parquet(str(snapshot / name))

        manifest["tables"][name] = str((snapshot / name).relative_to(folder))

    # Chỉ công bố khi mọi bảng đã xuất xong
    temp = folder / f"manifest-{run_id}.tmp"

    temp.write_text(json.dumps(manifest, indent=2))

    os.replace(temp, folder / "manifest.json")


def main():
    args = arguments()

    spark = SparkSession.builder.appName(
        f"contoso-{args.step}-{args.namespace}"
    ).getOrCreate()

    spark.sparkContext.setLogLevel("WARN")

    root = f"/data/lakehouse/{args.namespace}"

    steps = ["dimensions", "gold", "verify", "export"]

    selected = steps if args.step == "all" else [args.step]

    try:
        for step in selected:
            print(f"BẮT ĐẦU: {step}", flush=True)

            if step == "dimensions":
                load_dimensions(spark, root)
            elif step == "gold":
                build_gold(spark, root, args.business_date)
            elif step == "verify":
                verify(spark, root, args.namespace)
            else:
                export(spark, root, args.namespace)

            print(f"HOÀN THÀNH: {step}", flush=True)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
