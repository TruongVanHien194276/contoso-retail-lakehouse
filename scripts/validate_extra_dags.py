"""Kiểm DAG CDC và stack_check sau khi đã nạp xong lịch sử"""

import json
import subprocess
import time
from pathlib import Path

from validate_airflow import command, trigger


ROOT = Path(__file__).resolve().parents[1]
BASE = ["docker", "compose", "-f", "docker-compose.yml"]


def cdc(*args):
    subprocess.run(
        [*BASE, "-f", "compose.cdc.yml", *args], cwd=ROOT, check=True
    )


def wait_dag(dag_id):
    deadline = time.monotonic() + 180

    while time.monotonic() < deadline:
        output = command(
            [
                "exec",
                "-T",
                "postgres",
                "psql",
                "-U",
                "airflow",
                "-d",
                "airflow",
                "-Atc",
                f"SELECT count(*) FROM dag WHERE dag_id='{dag_id}'",
            ]
        ).strip()

        if output == "1":
            return

        time.sleep(5)

    raise TimeoutError(dag_id)


def main():
    cdc("stop", "redpanda", "connect", "ops-postgres")
    cdc("up", "-d", "--wait", "kafka-cdc")

    for folder in [
        "artifacts",
        "data/lakehouse",
        "data/exports",
        "data/checkpoints",
        "logs",
    ]:
        subprocess.run(["chmod", "-R", "a+rwX", folder], cwd=ROOT, check=True)

    command(
        [
            "up",
            "-d",
            "airflow-apiserver",
            "airflow-scheduler",
            "airflow-dag-processor",
            "spark-worker",
        ]
    )
    command(
        [
            "exec",
            "-T",
            "airflow-scheduler",
            "airflow",
            "pools",
            "set",
            "spark_one_job",
            "1",
            "Một Spark job mỗi lần",
        ]
    )
    wait_dag("contoso_cdc")

    runs = [trigger("contoso_cdc", {})]

    # Hai broker chạy luân phiên, stack_check dùng Redpanda
    cdc("stop", "kafka-cdc")
    subprocess.run(
        [*BASE, "up", "-d", "--wait", "redpanda"], cwd=ROOT, check=True
    )
    wait_dag("stack_check")
    runs.append(trigger("stack_check", {}))

    (ROOT / "artifacts/evidence/extra_airflow_runs.json").write_text(
        json.dumps(runs, indent=2)
    )
    command(
        [
            "stop",
            "airflow-scheduler",
            "airflow-dag-processor",
            "airflow-apiserver",
            "spark-worker",
            "spark-master",
        ]
    )
    subprocess.run([*BASE, "stop", "redpanda"], cwd=ROOT, check=True)

    print("DAG CDC VÀ STACK_CHECK: ĐẠT", flush=True)


if __name__ == "__main__":
    main()
