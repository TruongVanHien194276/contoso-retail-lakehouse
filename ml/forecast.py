"""Dự báo bằng mô hình đã chọn từ validation"""

import argparse
import json
import sys
from pathlib import Path

import pandas as pd


ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from ml.backend import load_model, predict
from ml.common import context_at
from ml.settings import check_forecast_cutoff, load_settings


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--namespace", default="history")
    parser.add_argument("--cutoff", default="2024-06-30")
    parser.add_argument("--horizon", type=int, default=7)
    args = parser.parse_args()

    folder = ROOT / "artifacts/ml"
    dataset = json.loads((folder / "dataset.json").read_text())
    choice = json.loads((folder / "selected_model.json").read_text())
    config = load_settings()

    assert dataset["namespace"] == args.namespace
    assert choice["source_snapshot"] == dataset["source_snapshot"]
    assert dataset["forecast_config"] == config, "Cần chạy lại backtest"
    check_forecast_cutoff(config, args.cutoff, dataset["to"], args.horizon)

    series = pd.read_parquet(folder / "series.parquet")
    context = context_at(series, args.cutoff, config["context_days"])
    pipeline, metadata = load_model(choice["model"], config["cpu_threads"])
    assert metadata["revision"] == choice["model_revision"]
    result = predict(
        pipeline,
        context,
        args.horizon,
        config["batch_size"],
        config["context_days"],
    )

    result["model"] = choice["model"]
    result["model_id"] = metadata["model_id"]
    result["model_revision"] = metadata["revision"]
    result["cutoff"] = pd.Timestamp(args.cutoff)
    result["source_snapshot"] = dataset["source_snapshot"]

    result.to_parquet(folder / "forecast.parquet", index=False)
    print(result.to_string(index=False))


if __name__ == "__main__":
    main()
