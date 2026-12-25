"""Đo nguồn bằng Spark để đối chiếu báo cáo DuckDB"""

import json
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = SparkSession.builder.appName("profile-contoso-source").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

source = (
    spark.read.option("header", True)
    .option("inferSchema", True)
    .csv("/data/replay/2024-01/sales.csv")
)
source.printSchema()
source.createOrReplaceTempView("source_sales")

summary = (
    spark.sql(
        """
        SELECT count(*) rows,
            count(DISTINCT struct(OrderKey, LineNumber)) distinct_keys,
            min(OrderDate) first_date, max(OrderDate) last_date,
            sum(Quantity) quantity FROM source_sales
        """
    )
    .first()
    .asDict()
)

summary = {
    key: str(value) if key.endswith("date") else value
    for key, value in summary.items()
}

summary["application_id"] = spark.sparkContext.applicationId

source.groupBy("CurrencyCode").count().orderBy(F.desc("count")).show()

Path("/artifacts/profile").mkdir(parents=True, exist_ok=True)
Path("/artifacts/profile/spark.json").write_text(json.dumps(summary, indent=2))

print(json.dumps(summary, indent=2))

spark.stop()
