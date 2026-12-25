"""DAG kiểm môi trường bằng SparkSubmitOperator

Sau khi dựng stack, bật DAG stack_check và chạy một lượt
STACK OK xác nhận kết nối Spark, Kafka, Delta và Iceberg
"""

import pendulum

from airflow.providers.apache.spark.operators.spark_submit import (
    SparkSubmitOperator,
)
from airflow.sdk import DAG

with DAG(
    dag_id="stack_check",
    schedule=None,
    start_date=pendulum.datetime(2024, 1, 1, tz="UTC"),
    catchup=False,
    tags=["platform"],
) as dag:
    SparkSubmitOperator(
        task_id="spark_kafka_delta_iceberg",
        conn_id="spark_default",
        application="/opt/airflow/jobs/stack_check.py",
        name="stack_check",
        driver_memory="768m",
        pool="spark_one_job",
        conf={
            "spark.cores.max": "1",
            "spark.executor.memory": "512m",
            "spark.sql.shuffle.partitions": "2",
            "spark.databricks.delta.snapshotPartitions": "2",
        },
    )
