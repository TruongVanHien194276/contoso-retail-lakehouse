"""Diễn tập phát lại 100 dòng, đo thời gian và kiểm Silver không đổi"""

import datetime as dt
import json
import subprocess
import sys
import time
from pathlib import Path


ROOT = Path(__file__).resolve().parents[1]


def run(name, args):
    path = ROOT / f"artifacts/logs/defense_{name}.log"

    with path.open("w") as log:
        subprocess.run(
            args,
            cwd=ROOT,
            stdout=log,
            stderr=subprocess.STDOUT,
            check=True,
            timeout=600,
        )


def main():
    evidence = ROOT / "artifacts/evidence"
    before = json.loads((evidence / "core.json").read_text())
    started = time.monotonic()

    run("broker", ["docker", "compose", "up", "-d", "--wait", "redpanda"])
    run(
        "producer",
        [
            sys.executable,
            "scripts/replay.py",
            "D",
            "--topic",
            "contoso.sales.core",
            "--limit",
            "100",
        ],
    )
    run(
        "stream",
        [
            "bash",
            "scripts/spark.sh",
            "/app/jobs/pipeline.py",
            "--namespace",
            "core",
            "--topic",
            "contoso.sales.core",
        ],
    )
    run(
        "verify",
        [
            "bash",
            "scripts/spark.sh",
            "/app/jobs/verify_stage2.py",
            "--namespace",
            "core",
            "--expected",
            "41583",
        ],
    )

    after = json.loads((evidence / "core.json").read_text())

    for field in ["silver_rows", "distinct_keys", "quantity", "net_local"]:
        assert before[field] == after[field]

    assert after["bronze_messages"] - before["bronze_messages"] == 100

    report = {
        "passed": True,
        "added_messages": 100,
        "before": before,
        "after": after,
        "seconds": round(time.monotonic() - started, 2),
        "checked_at": dt.datetime.now(dt.timezone.utc).isoformat(),
    }
    (evidence / "defense_demo.json").write_text(json.dumps(report, indent=2))

    print(json.dumps(report, indent=2), flush=True)


if __name__ == "__main__":
    main()
