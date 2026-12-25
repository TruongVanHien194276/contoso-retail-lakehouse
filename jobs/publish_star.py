"""Xuất fact chuẩn và kiểm join bốn dimension trên dữ liệu đã có"""

import json
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from star_model import publish_star


def main():
    spark = SparkSession.builder.appName("contoso-star-schema").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    reports = {}

    try:
        for namespace in ["core", "history"]:
            root = f"/data/lakehouse/{namespace}"
            wide = spark.read.format("delta").load(
                f"{root}/gold/fact_sales_line"
            )
            publish_star(wide, root)
            fact = spark.read.format("delta").load(
                f"{root}/gold/fact_sales_star"
            )
            expected = wide.count()

            assert fact.count() == expected
            assert not {"product_id", "store_id", "customer_id"} & set(
                fact.columns
            )

            joined = fact

            for name in ["product", "store", "customer"]:
                key = f"{name}_key"
                dimension = spark.read.format("delta").load(
                    f"{root}/gold/dim_{name}"
                )
                joined = joined.join(
                    F.broadcast(dimension.select(key)), key, "left_semi"
                )

            dates = spark.read.format("delta").load(f"{root}/gold/dim_date")
            joined = joined.join(
                F.broadcast(dates.alias("placed")),
                F.col("order_date_key") == F.col("placed.date_key"),
                "inner",
            ).join(
                F.broadcast(dates.alias("delivered")),
                F.col("delivery_date_key") == F.col("delivered.date_key"),
                "inner",
            )

            assert joined.count() == expected

            reports[namespace] = {
                "rows": expected,
                "grain": ["order_key", "line_number"],
                "foreign_keys": [
                    "product_key",
                    "store_key",
                    "customer_key",
                    "order_date_key",
                    "delivery_date_key",
                ],
                "joins_preserve_rows": True,
                "date_roles": ["placed", "delivered"],
                "application_id": spark.sparkContext.applicationId,
            }

        Path("/artifacts/evidence/star_schema.json").write_text(
            json.dumps(reports, indent=2)
        )
        print(json.dumps(reports, indent=2))
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
