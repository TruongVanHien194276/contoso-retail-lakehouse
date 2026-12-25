import argparse
import json
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

parser = argparse.ArgumentParser()
parser.add_argument("--namespace", default="demo")
parser.add_argument("--expected", type=int)
args = parser.parse_args()

spark = SparkSession.builder.appName("verify-stage2").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

root = f"/data/lakehouse/{args.namespace}"

sales = spark.read.format("delta").load(root + "/silver/sales_lines")
audit = spark.read.format("delta").load(root + "/silver/event_audit")
quarantine = spark.read.format("delta").load(root + "/silver/quarantine")

report = {
    "namespace": args.namespace,
    "bronze_messages": spark.read.format("delta")
    .load(root + "/bronze/sales_events")
    .count(),
    "audited_messages": audit.count(),
    "quarantine": quarantine.count(),
    "silver_rows": sales.count(),
    "distinct_keys": sales.select("order_key", "line_number")
    .distinct()
    .count(),
    "silver_violations": sales.filter(F.size("rule_ids") > 0).count(),
    "quantity": sales.agg(F.sum("quantity")).first()[0],
    "net_local": str(
        sales.agg(F.sum(F.col("quantity") * F.col("net_price"))).first()[0]
    ),
    "rules": {
        row.rule: row["count"]
        for row in audit.select(F.explode("rule_ids").alias("rule"))
        .groupBy("rule")
        .count()
        .collect()
    },
}

assert report["silver_rows"] == report["distinct_keys"]
assert report["silver_violations"] == 0
assert report["bronze_messages"] == report["audited_messages"]

assert (
    report["audited_messages"]
    == quarantine.count() + audit.filter(F.size("rule_ids") == 0).count()
)

if args.expected is not None:
    assert report["silver_rows"] == args.expected, report

    if args.expected == 41583:
        # So khóa hai chiều để phát hiện cả dòng thiếu và dòng thừa
        source = spark.read.option("header", True).csv(
            "/data/replay/2024-01/sales.csv"
        )

        source_keys = source.selectExpr(
            "cast(OrderKey as bigint) order_key",
            "cast(LineNumber as int) line_number",
        )

        keys = sales.select("order_key", "line_number")

        report["missing_source_keys"] = source_keys.join(
            keys, ["order_key", "line_number"], "left_anti"
        ).count()

        report["unexpected_keys"] = keys.join(
            source_keys, ["order_key", "line_number"], "left_anti"
        ).count()

        assert report["missing_source_keys"] == report["unexpected_keys"] == 0
folder = Path("/artifacts/evidence")

folder.mkdir(parents=True, exist_ok=True)

(folder / f"{args.namespace}.json").write_text(json.dumps(report, indent=2))

print(json.dumps(report, indent=2))

spark.stop()
