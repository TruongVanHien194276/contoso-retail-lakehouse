"""Đóng gói mã và kiểm mã băm trước khi thử triển khai"""

import argparse
import hashlib
import json
import shutil
import subprocess
import sys
import tarfile
from pathlib import Path


ROOT = Path(__file__).resolve().parents[1]
FOLDERS = [
    "jobs",
    "dags",
    "config",
    "dashboard",
    "scripts",
    "tests",
    "tools",
    "notebooks",
    "images",
    "infra",
    "ml",
    "reports",
    "presentation",
    "docs",
    ".github",
]
FILES = [
    "README.md",
    "DATASETS.md",
    "pyproject.toml",
    "uv.lock",
    "docker-compose.yml",
    "compose.lite.yml",
    "compose.mac.yml",
    "compose.cdc.yml",
    "compose.ci.yml",
    ".env.example",
]


def package(version):
    folder = ROOT / "artifacts/releases" / version

    folder.mkdir(parents=True, exist_ok=False)

    target = folder / "contoso.tar.gz"

    with tarfile.open(target, "w:gz") as archive:
        for name in FILES + FOLDERS:
            path = ROOT / name

            if not path.exists():
                continue

            def keep(item):
                if "__pycache__" in item.name or item.name.endswith(".pyc"):
                    return None

                return item

            archive.add(path, arcname=name, filter=keep)

    checksum = hashlib.sha256(target.read_bytes()).hexdigest()

    (folder / "manifest.json").write_text(
        json.dumps(
            {
                "version": version,
                "sha256": checksum,
                "archive": target.name,
            },
            indent=2,
        )
    )

    print(folder)


def stage(version, data_root=None, evidence_root=None):
    folder = ROOT / "artifacts/releases" / version

    meta = json.loads((folder / "manifest.json").read_text())

    target = folder / meta["archive"]

    assert hashlib.sha256(target.read_bytes()).hexdigest() == meta["sha256"]

    destination = ROOT / "artifacts/staging" / version

    destination.mkdir(parents=True, exist_ok=False)

    with tarfile.open(target) as archive:
        archive.extractall(destination, filter="data")

    # Dữ liệu thật giữ ở project, bản staging dùng riêng mã đã đóng gói
    source_data = Path(data_root).resolve() if data_root else ROOT / "data"
    (destination / "data").symlink_to(source_data, target_is_directory=True)

    (destination / "artifacts").mkdir()

    if (ROOT / "artifacts/ml").is_dir():
        (destination / "artifacts/ml").symlink_to(
            ROOT / "artifacts/ml", target_is_directory=True
        )

    source_evidence = (
        Path(evidence_root).resolve()
        if evidence_root
        else ROOT / "artifacts/evidence"
    )
    target_evidence = destination / "artifacts/evidence"
    target_evidence.mkdir()

    for name in ["gold_core.json", "dq.json", "cdc_validation.json"]:
        if (source_evidence / name).exists():
            shutil.copyfile(source_evidence / name, target_evidence / name)

    shutil.copyfile(folder / "manifest.json", destination / "release.json")

    print(destination)

    return destination


def deploy(version):
    destination = stage(version)

    # Kiểm app từ mã đã giải nén, không chạy lại mã trong thư mục gốc
    result = subprocess.run(
        [sys.executable, "-m", "pytest", "tests", "-q"],
        cwd=destination,
        text=True,
        capture_output=True,
    )

    (destination / "smoke.log").write_text(result.stdout + result.stderr)

    result.check_returncode()

    manifest = json.loads((destination / "release.json").read_text())
    manifest.update(
        {
            "status": "passed",
            "target": str(destination),
            "scope": "local app smoke, shared read-only Gold snapshot",
        }
    )

    target = ROOT / "artifacts/evidence/deploy_manifest.json"
    target.parent.mkdir(parents=True, exist_ok=True)
    target.write_text(json.dumps(manifest, indent=2))

    print(result.stdout)


def main():
    parser = argparse.ArgumentParser()

    parser.add_argument("action", choices=["package", "stage", "deploy"])
    parser.add_argument("--version", required=True)
    parser.add_argument("--data-root")
    parser.add_argument("--evidence-root")

    args = parser.parse_args()

    if not args.version.replace("-", "").replace(".", "").isalnum():
        parser.error("Phiên bản chỉ dùng chữ, số, dấu chấm và gạch ngang")

    if args.action == "package":
        package(args.version)
    elif args.action == "deploy":
        deploy(args.version)
    else:
        stage(args.version, args.data_root, args.evidence_root)


if __name__ == "__main__":
    main()
