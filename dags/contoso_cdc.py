"""Điều phối CDC đã có trong Kafka, không giữ nguồn chạy cùng Spark"""

from datetime import timedelta

import pendulum
from airflow.providers.apache.spark.operators.spark_submit import (
    SparkSubmitOperator,
)
from airflow.sdk import DAG


with DAG(
    dag_id="contoso_cdc",
    schedule=None,
    start_date=pendulum.datetime(2024, 1, 1, tz="UTC"),
    catchup=False,
    max_active_runs=1,
    default_args={
        "retries": 1,
        "retry_delay": timedelta(seconds=15),
        "pool": "spark_one_job",
    },
    tags=["contoso", "cdc", "iceberg"],
) as dag:
    previous = None

    for step in ["stream", "verify", "export"]:
        task = SparkSubmitOperator(
            task_id=step,
            application="/app/jobs/stream_store_policy_cdc.py",
            conn_id="spark_default",
            driver_memory="768m",
            conf={
                "spark.cores.max": "1",
                "spark.executor.memory": "512m",
                "spark.sql.shuffle.partitions": "2",
                "spark.databricks.delta.snapshotPartitions": "2",
            },
            application_args=["--step", step],
        )

        if previous is not None:
            previous >> task

        previous = task
