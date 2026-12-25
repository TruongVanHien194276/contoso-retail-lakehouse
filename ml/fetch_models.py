"""Tải đúng revision trước khi đo inference, giữ cache ngoài Git"""

import argparse
import json
import os
from pathlib import Path


ROOT = Path(__file__).resolve().parents[1]
os.environ["HF_HOME"] = str(ROOT / "artifacts/models")
os.environ["HF_HUB_DISABLE_XET"] = "1"

from huggingface_hub import snapshot_download


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--offline", action="store_true")
    args = parser.parse_args()
    models = json.loads((ROOT / "config/models.json").read_text())

    for name, model in models.items():
        snapshot_download(
            repo_id=model["model_id"],
            revision=model["revision"],
            allow_patterns=["*.json", "*.safetensors", "*.model"],
            max_workers=2,
            local_files_only=args.offline,
        )

        print(f"Đã tải: {name} / {model['revision']}", flush=True)


if __name__ == "__main__":
    main()
