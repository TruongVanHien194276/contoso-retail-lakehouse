"""Dừng container đang stream rồi khởi động lại từ đúng checkpoint"""

import json
import subprocess
import sys
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
compose = [
    "docker",
    "compose",
    "-f",
    "docker-compose.yml",
    "-f",
    "compose.lite.yml",
]


def main():
    subprocess.run(
        [
            sys.executable,
            "scripts/replay.py",
            "D",
            "--topic",
            "contoso.sales.live",
            "--limit",
            "100",
        ],
        cwd=ROOT,
        check=True,
    )

    command = [
        "bash",
        "scripts/spark.sh",
        "/app/jobs/pipeline.py",
        "--namespace",
        "live",
        "--topic",
        "contoso.sales.live",
        "--mode",
        "live",
    ]

    logpath = ROOT / "artifacts/logs/live_interrupted.log"

    with logpath.open("w") as log:
        process = subprocess.Popen(
            command, cwd=ROOT, stdout=log, stderr=subprocess.STDOUT
        )

        deadline = time.monotonic() + 180

        while "APPLICATION_ID=" not in logpath.read_text():
            if process.poll() is not None or time.monotonic() > deadline:
                raise RuntimeError("Live application failed to start")

            time.sleep(1)

        subprocess.run(
            [
                sys.executable,
                "scripts/replay.py",
                "D",
                "--topic",
                "contoso.sales.live",
                "--limit",
                "5000",
                "--rate",
                "1000",
            ],
            cwd=ROOT,
            check=True,
        )

        containers = subprocess.check_output(
            [*compose, "ps", "--all", "--quiet", "spark"], cwd=ROOT, text=True
        ).split()

        if len(containers) != 1:
            raise RuntimeError(
                f"Expected one live Spark container, got {containers}"
            )

        subprocess.run(
            ["docker", "stop", "--timeout", "5", containers[0]], check=True
        )

        process.wait(timeout=30)

    # Đọc tiếp phần chưa xử lý từ checkpoint cũ
    with (ROOT / "artifacts/logs/live_resumed.log").open("w") as log:
        subprocess.run(
            [*command[:-2], "--mode", "once"],
            cwd=ROOT,
            stdout=log,
            stderr=subprocess.STDOUT,
            check=True,
        )

    with (ROOT / "artifacts/logs/live_verify.log").open("w") as log:
        subprocess.run(
            [
                "bash",
                "scripts/spark.sh",
                "/app/jobs/verify_stage2.py",
                "--namespace",
                "live",
                "--expected",
                "5000",
            ],
            cwd=ROOT,
            stdout=log,
            stderr=subprocess.STDOUT,
            check=True,
        )

    result = json.loads((ROOT / "artifacts/evidence/live.json").read_text())

    print(json.dumps(result, indent=2))

    print("LIVE RESTART: PASS")


if __name__ == "__main__":
    main()
