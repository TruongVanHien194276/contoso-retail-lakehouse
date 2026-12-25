"""Nạp từng tháng qua Kafka/Spark rồi đối soát Gold sáu tháng"""

import json
import os
import subprocess
import sys
from pathlib import Path


ROOT = Path(__file__).resolve().parents[1]
LOGS = ROOT / "artifacts/logs"
EVIDENCE = ROOT / "artifacts/evidence"


def run(name, args, env=None):
    with (LOGS / f"{name}.log").open("w") as log:
        subprocess.run(
            args,
            cwd=ROOT,
            env=env,
            stdout=log,
            stderr=subprocess.STDOUT,
            check=True,
            timeout=1800,
        )

    print(f"ĐẠT: {name}", flush=True)


def main():
    LOGS.mkdir(parents=True, exist_ok=True)
    EVIDENCE.mkdir(parents=True, exist_ok=True)

    run(
        "history_stop_cdc",
        [
            "docker",
            "compose",
            "-f",
            "docker-compose.yml",
            "-f",
            "compose.cdc.yml",
            "stop",
            "connect",
            "ops-postgres",
            "kafka-cdc",
            "airflow-scheduler",
            "airflow-dag-processor",
            "airflow-apiserver",
            "airflow-triggerer",
            "spark-worker",
            "spark-master",
            "jupyter",
        ],
    )
    run(
        "history_broker",
        ["docker", "compose", "up", "-d", "--wait", "redpanda"],
    )

    state_path = EVIDENCE / "history_backfill.json"
    state = json.loads(state_path.read_text()) if state_path.exists() else {}

    for number in range(1, 7):
        month = f"2024-{number:02d}"

        if month in state:
            print(f"Đã nạp: {month}", flush=True)
            continue

        run(
            f"history_{month}_prepare",
            [
                sys.executable,
                "scripts/prepare_data.py",
                "--month",
                month,
            ],
        )

        environment = {**os.environ, "REPLAY_MONTH": month}
        run(
            f"history_{month}_producer",
            [
                sys.executable,
                "scripts/replay.py",
                "D",
                "--rate",
                "0",
                "--topic",
                "contoso.sales.history",
            ],
            env=environment,
        )

        run(
            f"history_{month}_stream",
            [
                "bash",
                "scripts/spark.sh",
                "/app/jobs/pipeline.py",
                "--namespace",
                "history",
                "--topic",
                "contoso.sales.history",
            ],
        )

        source = json.loads(
            (ROOT / f"artifacts/profile/{month}.json").read_text()
        )
        state[month] = {"source_rows": source["rows"], "stream_success": True}
        state_path.write_text(json.dumps(state, indent=2))

    run(
        "history_gold",
        [
            "bash",
            "scripts/spark.sh",
            "/app/jobs/batch.py",
            "--namespace",
            "history",
            "--step",
            "all",
        ],
    )

    gold = json.loads((EVIDENCE / "gold_history.json").read_text())
    expected = sum(item["source_rows"] for item in state.values())

    assert gold["rows"] == expected

    print(f"HISTORY ĐẠT: {expected:,} dòng, đủ sáu tháng", flush=True)


if __name__ == "__main__":
    main()
