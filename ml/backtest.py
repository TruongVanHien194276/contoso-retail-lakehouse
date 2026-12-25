"""So bốn mô hình trên cùng dữ liệu, chạy mỗi mô hình một tiến trình"""

import argparse
import json
import resource
import subprocess
import sys
import time
from pathlib import Path

import pandas as pd


ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from ml.backend import load_model, predict
from ml.common import context_at, metrics
from ml.prepare import prepare
from ml.settings import load_settings


MODELS = [
    "seasonal-naive",
    "chronos-2-small",
    "chronos-3-mini",
    "chronos-3-tiny",
]
FOLDER = ROOT / "artifacts/ml"


def worker(name):
    config = load_settings()
    dataset = json.loads((FOLDER / "dataset.json").read_text())
    assert dataset["forecast_config"] == config, (
        "Cấu hình đã đổi giữa lượt chạy"
    )
    series = pd.read_parquet(FOLDER / "series.parquet")
    series["ds"] = pd.to_datetime(series["ds"])

    started = time.perf_counter()
    pipeline, metadata = load_model(name, config["cpu_threads"])
    load_seconds = time.perf_counter() - started

    warm = context_at(
        series, config["validation_cutoffs"][0], config["context_days"]
    )
    predict(
        pipeline,
        warm,
        config["horizon"],
        config["batch_size"],
        config["context_days"],
    )

    predictions = []
    timings = []

    for split in ["validation", "test"]:
        for cutoff in config[f"{split}_cutoffs"]:
            context = context_at(series, cutoff, config["context_days"])
            assert context["ds"].max() <= pd.Timestamp(cutoff)

            start = time.perf_counter()
            forecast = predict(
                pipeline,
                context,
                config["horizon"],
                config["batch_size"],
                config["context_days"],
            )
            elapsed = time.perf_counter() - start

            result = forecast.merge(
                series,
                on=["series_id", "ds"],
                how="left",
                validate="one_to_one",
            )
            assert result["y"].notna().all()
            assert len(result) == config["horizon"] * len(
                dataset["selected_series"]
            )

            result["cutoff"] = pd.Timestamp(cutoff)
            result["horizon"] = (result["ds"] - result["cutoff"]).dt.days
            assert result["horizon"].between(1, config["horizon"]).all()

            result["split"] = split
            result["model"] = name
            result["model_id"] = metadata["model_id"]
            result["model_revision"] = metadata["revision"]
            result["source_snapshot"] = dataset["source_snapshot"]

            predictions.append(result)
            timings.append(
                {"split": split, "cutoff": cutoff, "seconds": elapsed}
            )

    combined = pd.concat(predictions, ignore_index=True)
    combined.to_parquet(FOLDER / f"backtest_{name}.parquet", index=False)

    summary = []

    for split, frame in combined.groupby("split"):
        summary.append({"model": name, "split": split, **metrics(frame)})

    final_context = context_at(
        series, config["final_cutoff"], config["context_days"]
    )
    future = predict(
        pipeline,
        final_context,
        config["horizon"],
        config["batch_size"],
        config["context_days"],
    )
    future["model"] = name
    future["model_id"] = metadata["model_id"]
    future["model_revision"] = metadata["revision"]
    future["cutoff"] = pd.Timestamp(config["final_cutoff"])
    future["source_snapshot"] = dataset["source_snapshot"]
    future.to_parquet(FOLDER / f"forecast_{name}.parquet", index=False)

    peak = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    peak_mib = peak / (1024 * 1024 if sys.platform == "darwin" else 1024)
    durations = pd.Series([item["seconds"] for item in timings])
    performance = {
        "model": name,
        "model_id": metadata["model_id"],
        "revision": metadata["revision"],
        "load_seconds": load_seconds,
        "inference_median_seconds": float(durations.median()),
        "inference_p90_seconds": float(durations.quantile(0.9)),
        "peak_process_mib": peak_mib,
        "timing_unit": (
            f"Một cutoff × {len(dataset['selected_series'])} chuỗi "
            f"× {config['horizon']} ngày, sau warmup"
        ),
        "cpu_threads": config["cpu_threads"],
        "source_snapshot": dataset["source_snapshot"],
        "folds": timings,
    }

    (FOLDER / f"result_{name}.json").write_text(
        json.dumps({"scores": summary, "performance": performance}, indent=2)
    )

    print(f"ĐẠT: {name}", flush=True)


def combine():
    scores = []
    performance = []
    predictions = []
    forecasts = []

    for model in MODELS:
        result = json.loads((FOLDER / f"result_{model}.json").read_text())
        scores.extend(result["scores"])
        performance.append(
            {k: v for k, v in result["performance"].items() if k != "folds"}
        )
        numeric = {"p10": "float64", "p50": "float64", "p90": "float64"}
        predictions.append(
            pd.read_parquet(FOLDER / f"backtest_{model}.parquet").astype(
                numeric
            )
        )
        forecasts.append(
            pd.read_parquet(FOLDER / f"forecast_{model}.parquet").astype(
                numeric
            )
        )

    leaderboard = pd.DataFrame(scores)
    perf = pd.DataFrame(performance)
    all_predictions = pd.concat(predictions, ignore_index=True)
    all_forecasts = pd.concat(forecasts, ignore_index=True)

    leaderboard.to_csv(FOLDER / "leaderboard.csv", index=False)
    perf.to_csv(FOLDER / "performance.csv", index=False)
    all_predictions.to_parquet(
        FOLDER / "backtest_predictions.parquet", index=False
    )
    all_forecasts.to_parquet(
        FOLDER / "forecasts_all_models.parquet", index=False
    )

    by_horizon = []

    for (model, split, horizon), frame in all_predictions.groupby(
        ["model", "split", "horizon"]
    ):
        by_horizon.append(
            {
                "model": model,
                "split": split,
                "horizon": int(horizon),
                **metrics(frame),
            }
        )

    pd.DataFrame(by_horizon).to_csv(
        FOLDER / "horizon_metrics.csv", index=False
    )

    config = load_settings()
    validation = leaderboard.loc[leaderboard["split"] == "validation"]
    best = validation["wape_pct"].min()
    eligible = validation.loc[
        validation["wape_pct"] <= best + config["near_best_wape_points"]
    ].merge(perf, on="model", validate="one_to_one")
    selected = eligible.sort_values(
        ["peak_process_mib", "inference_median_seconds"]
    ).iloc[0]

    choice = {
        "model": selected["model"],
        "model_id": selected["model_id"],
        "model_revision": selected["revision"],
        "validation_wape_pct": float(selected["wape_pct"]),
        "best_validation_wape_pct": float(best),
        "reason": (
            "Trong 1 điểm % WAPE tốt nhất trên validation, "
            "ưu tiên ít RAM rồi inference nhanh"
        ),
        "source_snapshot": selected["source_snapshot"],
        "selection_uses_test": False,
    }
    (FOLDER / "selected_model.json").write_text(json.dumps(choice, indent=2))

    chosen_forecast = all_forecasts.loc[
        all_forecasts["model"] == choice["model"]
    ]
    chosen_forecast.to_parquet(FOLDER / "forecast.parquet", index=False)

    write_card(leaderboard, choice)
    print(json.dumps(choice, indent=2), flush=True)


def write_card(leaderboard, choice):
    dataset = json.loads((FOLDER / "dataset.json").read_text())
    config = dataset["forecast_config"]
    selected = leaderboard.loc[
        (leaderboard["model"] == choice["model"])
        & (leaderboard["split"] == "test")
    ].iloc[0]

    lines = [
        "# Hồ sơ dự báo số lượng bán",
        "",
        f"- Chọn {choice['model']} bằng tập validation, không chọn bằng test",
        f"- WAPE validation {choice['validation_wape_pct']:.2f}%",
        f"- WAPE test {selected['wape_pct']:.2f}%, "
        f"MAE {selected['mae']:.2f} sản phẩm/ngày/nhóm",
        f"- Snapshot Gold: `{dataset['source_snapshot']}`",
        "- Chuỗi được chọn bằng số lượng 01–04/2024, trước thời gian đánh giá",
        "- Validation: 06/05–02/06, test: 03/06–30/06/2024, "
        "mỗi mốc dự báo 7 ngày",
        f"- Context tối đa {config['context_days']} ngày, "
        f"CPU {config['cpu_threads']} thread, "
        f"horizon {config['horizon']} ngày",
        "- Các model Chronos chạy zero-shot, không fine-tune trên máy 8 GB",
        "- Baseline chỉ có P50, không gán dải dự báo giả cho baseline",
        "- P10–P90 là dải mục tiêu 80%, xem coverage thực đo ở leaderboard",
        "- Dữ liệu mô phỏng, chưa biết tồn kho, "
        "không coi số bán là toàn bộ nhu cầu",
        "- Inference đo sau warmup, RAM là peak của một tiến trình mỗi model",
        "- Benchmark sáu tháng chưa đảm bảo độ chính xác "
        "khi mùa vụ hoặc hành vi đổi",
    ]

    (FOLDER / "model_card.md").write_text("\n".join(lines) + "\n")


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--namespace", default="history")
    parser.add_argument("--worker", choices=MODELS)
    args = parser.parse_args()

    if args.worker:
        worker(args.worker)
        return

    prepare(args.namespace)
    (ROOT / "artifacts/logs").mkdir(parents=True, exist_ok=True)

    for model in MODELS:
        with (ROOT / f"artifacts/logs/ml_{model}.log").open("w") as log:
            subprocess.run(
                [sys.executable, __file__, "--worker", model],
                cwd=ROOT,
                stdout=log,
                stderr=subprocess.STDOUT,
                check=True,
                timeout=1800,
            )

        print(f"Đã đánh giá: {model}", flush=True)

    combine()


if __name__ == "__main__":
    main()
