"""Chạy tuần tự các bài nghiệm thu, dừng ngay khi một lệnh lỗi"""

import argparse
import json
import subprocess
import sys
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
LOGS = ROOT / "artifacts/logs"
LOGS.mkdir(parents=True, exist_ok=True)


def run(name, command):
    start = time.monotonic()

    with (LOGS / f"{name}.log").open("w") as log:
        subprocess.run(
            command, cwd=ROOT, stdout=log, stderr=subprocess.STDOUT, check=True
        )

    print(f"{name}: PASS ({time.monotonic() - start:.1f}s)", flush=True)


def spark(name, job, *args):
    run(name, ["bash", "scripts/spark.sh", f"/app/jobs/{job}", *args])


def replay(name, *args):
    run(
        name,
        [sys.executable, "scripts/replay.py", "D", "--rate", "1000", *args],
    )


def main():
    parser = argparse.ArgumentParser()

    parser.add_argument("--resume-core", action="store_true")

    args = parser.parse_args()

    if not args.resume_core:
        replay("core_producer", "--topic", "contoso.sales.core")

        spark(
            "core_pipeline",
            "pipeline.py",
            "--namespace",
            "core",
            "--topic",
            "contoso.sales.core",
        )

    spark(
        "core_verify",
        "verify_stage2.py",
        "--namespace",
        "core",
        "--expected",
        "41583",
    )

    before = json.loads((ROOT / "artifacts/evidence/core.json").read_text())

    replay("core_replay", "--topic", "contoso.sales.core", "--limit", "5000")

    spark(
        "core_resume",
        "pipeline.py",
        "--namespace",
        "core",
        "--topic",
        "contoso.sales.core",
    )

    spark(
        "core_verify_replay",
        "verify_stage2.py",
        "--namespace",
        "core",
        "--expected",
        "41583",
    )

    after = json.loads((ROOT / "artifacts/evidence/core.json").read_text())

    for key in ["silver_rows", "distinct_keys", "quantity", "net_local"]:
        assert before[key] == after[key], key

    (ROOT / "artifacts/evidence/replay_comparison.json").write_text(
        json.dumps(
            {"before": before, "after": after, "passed": True}, indent=2
        )
    )

    replay(
        "dq_producer",
        "--topic",
        "contoso.sales.dq",
        "--limit",
        "5000",
        "--dirty",
        "0.01",
        "--garbage",
        "0.005",
        "--duplicates",
        "0.02",
        "--late",
        "0.02",
        "--late-by",
        "100",
        "--seed",
        "42",
    )

    spark(
        "dq_pipeline",
        "pipeline.py",
        "--namespace",
        "dq",
        "--topic",
        "contoso.sales.dq",
    )

    spark("dq_verify", "verify_stage2.py", "--namespace", "dq")

    dq = json.loads((ROOT / "artifacts/evidence/dq.json").read_text())

    assert dq["quarantine"] > 0

    controls = list(
        (ROOT / "data/replay/2024-01/source/D/_replay").glob(
            "contoso.sales.dq_*.json"
        )
    )

    sent = [json.loads(path.read_text()) for path in controls]

    assert all(control["delivery_errors"] == 0 for control in sent)

    assert dq["bronze_messages"] == sum(
        control["messages_total"] for control in sent
    )

    print("CORE, REPLAY, DQ: PASS", flush=True)


if __name__ == "__main__":
    main()
