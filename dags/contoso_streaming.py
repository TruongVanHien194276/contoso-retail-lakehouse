"""Điều phối Kafka → Bronze → Silver và kiểm chất lượng"""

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
    dag_id="contoso_streaming",
    schedule=None,
    start_date=pendulum.datetime(2024, 1, 1, tz="UTC"),
    catchup=False,
    max_active_runs=1,
    params={
        "namespace": Param("core", type="string", pattern="^[a-zA-Z0-9_]+$"),
        "topic": Param(
            "contoso.sales.core", type="string", pattern="^[a-zA-Z0-9._-]+$"
        ),
    },
    default_args={
        "retries": 1,
        "retry_delay": timedelta(seconds=15),
        "pool": "spark_one_job",
    },
    tags=["contoso", "streaming"],
) as dag:
    stream = SparkSubmitOperator(
        task_id="kafka_bronze_silver",
        application="/app/jobs/pipeline.py",
        conn_id="spark_default",
        driver_memory="768m",
        conf=CONF,
        application_args=[
            "--namespace",
            "{{ params.namespace }}",
            "--topic",
            "{{ params.topic }}",
            "--mode",
            "once",
        ],
    )

    quality = SparkSubmitOperator(
        task_id="quality",
        application="/app/jobs/verify_stage2.py",
        conn_id="spark_default",
        driver_memory="768m",
        conf=CONF,
        application_args=["--namespace", "{{ params.namespace }}"],
    )

    stream >> quality
