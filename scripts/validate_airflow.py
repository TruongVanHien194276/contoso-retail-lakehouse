"""Chạy hai DAG và kiểm kết quả khi nạp lại cùng ngày"""

import json
import subprocess
import time
import uuid
from pathlib import Path


ROOT = Path(__file__).resolve().parents[1]
COMPOSE = [
    "docker",
    "compose",
    "-f",
    "docker-compose.yml",
    "-f",
    "compose.mac.yml",
]


def command(args):
    result = subprocess.run(
        [*COMPOSE, *args],
        cwd=ROOT,
        text=True,
        capture_output=True,
        check=True,
        timeout=120,
    )

    return result.stdout


def trigger(dag_id, conf):
    run_id = f"verify-{uuid.uuid4().hex[:12]}"

    command(
        [
            "exec",
            "-T",
            "airflow-scheduler",
            "airflow",
            "dags",
            "unpause",
            dag_id,
            "--yes",
        ]
    )

    output = command(
        [
            "exec",
            "-T",
            "airflow-scheduler",
            "airflow",
            "dags",
            "trigger",
            dag_id,
            "--run-id",
            run_id,
            "--conf",
            json.dumps(conf),
        ]
    )

    print(output, flush=True)

    started = time.monotonic()

    while time.monotonic() - started < 1200:
        query = (
            "SELECT state FROM dag_run "
            f"WHERE dag_id='{dag_id}' AND run_id='{run_id}'"
        )

        state = command(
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
                query,
            ]
        ).strip()

        print(f"{dag_id} / {run_id}: {state}", flush=True)

        if state == "success":
            return {
                "dag_id": dag_id,
                "run_id": run_id,
                "state": state,
                "seconds": round(time.monotonic() - started, 1),
            }

        if state == "failed":
            raise RuntimeError(f"DAG lỗi: {dag_id}, {run_id}")

        time.sleep(10)

    raise TimeoutError(run_id)


def main():
    evidence = ROOT / "artifacts/evidence"

    original = json.loads((evidence / "gold_core.json").read_text())

    runs = []

    runs.append(
        trigger(
            "contoso_streaming",
            {"namespace": "core", "topic": "contoso.sales.core"},
        )
    )

    for _ in range(2):
        runs.append(
            trigger(
                "contoso_batch",
                {"namespace": "core", "business_date": "2024-01-02"},
            )
        )

        result = json.loads((evidence / "gold_core.json").read_text())

        for field in [
            "rows",
            "quantity",
            "revenue_usd",
            "gross_profit_usd",
            "dimension_counts",
        ]:
            assert original[field] == result[field], field

        (evidence / "airflow_runs.json").write_text(json.dumps(runs, indent=2))

    print("HAI DAG VÀ NẠP LẠI: ĐẠT", flush=True)


if __name__ == "__main__":
    main()
