"""Gom bằng chứng tổng hợp để đưa lên Git, không lấy dữ liệu khách hàng"""

import json
import shutil
from datetime import datetime, timezone
from pathlib import Path


ROOT = Path(__file__).resolve().parents[1]
REPORTS = ROOT / "reports"
EVIDENCE = ROOT / "artifacts/evidence"
PROOFS = [
    "gold_core.json",
    "gold_history.json",
    "dq.json",
    "live.json",
    "replay_comparison.json",
    "star_schema.json",
    "cdc_validation.json",
    "airflow_runs.json",
    "extra_airflow_runs.json",
    "defense_demo.json",
    "ci_deploy_manifest.json",
    "business_insights.json",
]


def main():
    REPORTS.mkdir(exist_ok=True)
    proofs = {}

    for name in PROOFS:
        value = json.loads((EVIDENCE / name).read_text())
        proofs[name.removesuffix(".json")] = value

    for name in ["forecast_validation.json", "stages67.json"]:
        if (EVIDENCE / name).exists():
            proofs[name.removesuffix(".json")] = json.loads(
                (EVIDENCE / name).read_text()
            )

    fixture = json.loads((ROOT / "work/ci/last_run.json").read_text())
    fixture.pop("data")
    fixture.pop("evidence")
    proofs["local_ci_fixture"] = fixture
    proofs["model_selection"] = json.loads(
        (ROOT / "artifacts/ml/selected_model.json").read_text()
    )
    deployment = EVIDENCE / "deploy_manifest.json"

    if deployment.exists():
        current = json.loads(deployment.read_text())
        current.pop("target", None)
        proofs["local_deployment"] = current
    proofs["collected_at"] = datetime.now(timezone.utc).isoformat()
    proofs["scope"] = "Các lượt chạy thực tế tại máy, CI GitHub xem Actions"
    proofs["currency_note"] = "net_local trong bằng chứng cũ là giá cơ sở USD"

    (REPORTS / "verification.json").write_text(
        json.dumps(proofs, ensure_ascii=False, indent=2) + "\n"
    )

    for name in [
        "leaderboard.csv",
        "performance.csv",
        "horizon_metrics.csv",
    ]:
        shutil.copyfile(ROOT / "artifacts/ml" / name, REPORTS / name)

    print("Đã gom bằng chứng tổng hợp vào reports/")


if __name__ == "__main__":
    main()
