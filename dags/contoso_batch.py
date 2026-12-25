"""Nạp dimension và Gold theo ngày, chạy một Spark job mỗi lần"""

from datetime import timedelta

import pendulum
from airflow.providers.apache.spark.operators.spark_submit import (
    SparkSubmitOperator,
)
from airflow.sdk import DAG, Param


CONF = {
    "spark.cores.max": "1",
    "spark.executor.memory": "512m",
    "spark.sql.shuffle.partitions": "2",
    "spark.databricks.delta.snapshotPartitions": "2",
}

with DAG(
    dag_id="contoso_batch",
    schedule="0 2 * * *",
    start_date=pendulum.datetime(2024, 1, 1, tz="UTC"),
    end_date=pendulum.datetime(2024, 2, 1, tz="UTC"),
    catchup=False,
    max_active_runs=1,
    params={
        "namespace": Param("core", type="string", pattern="^[a-zA-Z0-9_]+$"),
        "business_date": Param(None, type=["null", "string"], format="date"),
    },
    default_args={
        "retries": 1,
        "retry_delay": timedelta(seconds=15),
        "pool": "spark_one_job",
    },
    tags=["contoso", "batch"],
) as dag:
    previous = None

    for step in ["dimensions", "gold", "verify", "export"]:
        task = SparkSubmitOperator(
            task_id=step,
            application="/app/jobs/batch.py",
            conn_id="spark_default",
            driver_memory="768m",
            conf=CONF,
            application_args=[
                "--namespace",
                "{{ params.namespace }}",
                "--step",
                step,
                *(
                    ["--business-date", "{{ params.business_date or ds }}"]
                    if step == "gold"
                    else []
                ),
            ],
        )

        if previous is not None:
            previous >> task

        previous = task
