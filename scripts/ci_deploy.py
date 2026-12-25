"""Đóng gói và thử triển khai trên Gold fixture đã qua pipeline"""

import json
import os
import shutil
import subprocess
import sys
from pathlib import Path


ROOT = Path(__file__).resolve().parents[1]


def run(*args):
    subprocess.run([sys.executable, *args], cwd=ROOT, check=True)


def main():
    source = json.loads((ROOT / "work/ci/last_run.json").read_text())
    version = "ci-" + os.environ.get("GITHUB_SHA", source["run_id"])[:12]
    data = Path(source["data"])
    evidence = Path(source["evidence"])

    cdc = ROOT / "data/exports/ops"

    if cdc.exists():
        shutil.copytree(cdc, data / "exports/ops", dirs_exist_ok=True)

    proof = ROOT / "artifacts/evidence/cdc_validation.json"

    if proof.exists():
        shutil.copyfile(proof, evidence / proof.name)

    run("scripts/release.py", "package", "--version", version)
    run(
        "scripts/release.py",
        "stage",
        "--version",
        version,
        "--data-root",
        str(data),
        "--evidence-root",
        str(evidence),
    )

    destination = ROOT / "artifacts/staging" / version

    with (destination / "smoke.log").open("w") as log:
        subprocess.run(
            [
                sys.executable,
                str(destination / "scripts/smoke_dashboard.py"),
                "--expected",
                "500",
            ],
            cwd=destination,
            stdout=log,
            stderr=subprocess.STDOUT,
            check=True,
            timeout=300,
        )

    manifest = json.loads((destination / "release.json").read_text())
    manifest.update(
        status="passed",
        scope="staging app trên Gold fixture 500 dòng",
        app_smoke=json.loads(
            (destination / "artifacts/evidence/app_smoke.json").read_text()
        ),
    )
    (ROOT / "artifacts/evidence/ci_deploy_manifest.json").write_text(
        json.dumps(manifest, indent=2)
    )

    print("ĐÓNG GÓI VÀ TRIỂN KHAI FIXTURE: ĐẠT", flush=True)


if __name__ == "__main__":
    main()
