"""Chạy lần lượt dự báo, kiểm thử, đóng gói và thử mở app đã triển khai"""

import argparse
import json
import platform
import socket
import subprocess
import sys
import time
import urllib.error
import urllib.request
import uuid
from datetime import datetime, timezone
from pathlib import Path


ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from ml.settings import load_settings


def read_json(path):
    return json.loads(path.read_text())


def check_http(destination, log_path):
    with socket.socket() as probe:
        probe.bind(("127.0.0.1", 0))
        port = probe.getsockname()[1]

    args = [
        sys.executable,
        "-m",
        "streamlit",
        "run",
        str(destination / "dashboard/app.py"),
        "--server.address",
        "127.0.0.1",
        "--server.port",
        str(port),
        "--server.headless",
        "true",
        "--browser.gatherUsageStats",
        "false",
    ]

    with log_path.open("w") as log:
        process = subprocess.Popen(
            args, cwd=destination, stdout=log, stderr=subprocess.STDOUT
        )

        try:
            deadline = time.monotonic() + 45

            while time.monotonic() < deadline:
                if process.poll() is not None:
                    raise RuntimeError("App staging đã dừng, xem http.log")

                try:
                    with urllib.request.urlopen(
                        f"http://127.0.0.1:{port}/_stcore/health", timeout=2
                    ) as response:
                        if response.read().decode() == "ok":
                            return {"passed": True, "port": port}
                except (urllib.error.URLError, TimeoutError):
                    time.sleep(0.5)

            raise TimeoutError("App staging chưa healthy sau 45 giây")
        finally:
            # Chỉ dừng server do lượt nghiệm thu này tạo
            process.terminate()

            try:
                process.wait(timeout=10)
            except subprocess.TimeoutExpired:
                process.kill()
                process.wait(timeout=5)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--backfill", action="store_true")
    parser.add_argument("--offline-models", action="store_true")
    parser.add_argument("--demo", action="store_true")
    args = parser.parse_args()

    stamp = datetime.now(timezone.utc).strftime("%Y%m%d-%H%M%S")
    version = f"stage67-{stamp}-{uuid.uuid4().hex[:6]}"
    logs = ROOT / "artifacts/logs" / version
    logs.mkdir(parents=True)
    config = load_settings()
    report = {
        "version": version,
        "started_at": datetime.now(timezone.utc).isoformat(),
        "machine": platform.machine(),
        "python": platform.python_version(),
        "config": config,
        "passed": False,
        "steps": [],
    }
    evidence = ROOT / "artifacts/evidence"
    evidence.mkdir(parents=True, exist_ok=True)
    started = time.monotonic()

    def run(name, command, cwd=ROOT, timeout=1800):
        step = {
            "name": name,
            "log": str((logs / f"{name}.log").relative_to(ROOT)),
        }
        report["steps"].append(step)
        begin = time.monotonic()
        print(f"Đang chạy: {name}", flush=True)

        with (logs / f"{name}.log").open("w") as log:
            result = subprocess.run(
                command,
                cwd=cwd,
                stdout=log,
                stderr=subprocess.STDOUT,
                timeout=timeout,
                check=False,
            )

        step.update(seconds=round(time.monotonic() - begin, 2))
        step["passed"] = result.returncode == 0
        result.check_returncode()
        print(f"ĐẠT: {name}", flush=True)

    def python(name, *command, **kwargs):
        run(name, [sys.executable, *command], **kwargs)

    try:
        core = read_json(ROOT / "data/exports/core/manifest.json")
        assert core["fact_rows"] == 41583, "Cần hoàn thành Gold tháng 01 trước"
        assert (ROOT / "data/exports/ops/manifest.json").exists(), "Thiếu CDC"

        run(
            "stop_heavy_services",
            [
                "docker",
                "compose",
                "-f",
                "docker-compose.yml",
                "-f",
                "compose.cdc.yml",
                "stop",
                "airflow-scheduler",
                "airflow-dag-processor",
                "airflow-apiserver",
                "airflow-triggerer",
                "spark-worker",
                "spark-master",
                "jupyter",
                "redpanda",
                "kafka-cdc",
                "connect",
                "ops-postgres",
            ],
        )

        if args.backfill:
            python(
                "history_backfill",
                "scripts/backfill_history.py",
                timeout=10800,
            )
            run(
                "stop_history_broker",
                ["docker", "compose", "stop", "redpanda"],
            )

        assert (ROOT / "data/exports/history/manifest.json").exists(), (
            "Thiếu Gold history, cần chạy thêm --backfill"
        )
        offline = ["--offline"] if args.offline_models else []
        python("fetch_models", "ml/fetch_models.py", *offline)
        python("backtest", "ml/backtest.py", "--namespace", "history")
        python(
            "forecast",
            "ml/forecast.py",
            "--namespace",
            "history",
            "--cutoff",
            config["final_cutoff"],
            "--horizon",
            str(config["horizon"]),
        )
        python("forecast_validation", "scripts/validate_forecasting.py")
        report["forecast"] = read_json(evidence / "forecast_validation.json")

        python("ruff_check", "-m", "ruff", "check", ".")
        python("ruff_format", "-m", "ruff", "format", "--check", ".")
        python("tests", "-m", "pytest", "tests", "-q")

        if args.demo:
            try:
                python("defense_replay", "scripts/check_defense_replay.py")
                report["demo"] = read_json(evidence / "defense_demo.json")
            finally:
                run(
                    "stop_demo_broker",
                    ["docker", "compose", "stop", "redpanda"],
                )

        python(
            "package", "scripts/release.py", "package", "--version", version
        )
        python("deploy", "scripts/release.py", "deploy", "--version", version)
        destination = ROOT / "artifacts/staging" / version

        python(
            "staged_app",
            str(destination / "scripts/smoke_dashboard.py"),
            "--expected",
            "41583",
            cwd=destination,
        )
        smoke = read_json(destination / "artifacts/evidence/app_smoke.json")
        assert smoke["cdc_data_present"] and smoke["ml_data_present"]
        report["app_smoke"] = smoke
        report["http"] = check_http(destination, logs / "http.log")
        report["release"] = read_json(destination / "release.json")
        report["passed"] = True
    finally:
        report["finished_at"] = datetime.now(timezone.utc).isoformat()
        report["seconds"] = round(time.monotonic() - started, 2)
        (evidence / "stages67.json").write_text(
            json.dumps(report, ensure_ascii=False, indent=2)
        )

    print(f"GIAI ĐOẠN 6–7: ĐẠT · {version}", flush=True)


if __name__ == "__main__":
    main()
