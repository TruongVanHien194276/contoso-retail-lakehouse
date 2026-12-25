"""Đối chiếu dự báo với Gold, lịch đánh giá và báo cáo đã xuất"""

import json
import sys
from datetime import datetime, timezone
from pathlib import Path

import duckdb
import numpy as np
import pandas as pd


ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from dashboard.data import snapshot
from ml.common import metrics
from ml.settings import load_settings


FOLDER = ROOT / "artifacts/ml"
MODELS = [
    "seasonal-naive",
    "chronos-2-small",
    "chronos-3-mini",
    "chronos-3-tiny",
]


def check_grid(frame, config, series, *, future=False):
    # So đủ khóa ngày/nhóm/model, không chỉ so tổng số dòng
    columns = ["model", "series_id", "cutoff", "ds"]
    expected = set()

    schedules = (
        {"future": [config["final_cutoff"]]}
        if future
        else {
            split: config[f"{split}_cutoffs"]
            for split in ["validation", "test"]
        }
    )

    if not future:
        columns.append("split")

    for split, cutoffs in schedules.items():
        for cutoff in cutoffs:
            cutoff = pd.Timestamp(cutoff)

            for name in MODELS:
                for category in series:
                    for step in range(1, config["horizon"] + 1):
                        key = (
                            name,
                            category,
                            cutoff,
                            cutoff + pd.Timedelta(days=step),
                        )
                        expected.add(key if future else (*key, split))

    actual = set(frame[columns].itertuples(index=False, name=None))
    assert len(frame) == len(actual), "Trùng khóa dự báo"
    assert actual == expected, "Thiếu/thừa model, nhóm, cutoff hoặc ngày"
    assert np.isfinite(frame["p50"]).all(), "Dự báo có NaN/inf"
    assert frame["p50"].ge(0).all(), "Dự báo số lượng âm"

    baseline = frame["model"] == "seasonal-naive"
    assert frame.loc[baseline, ["p10", "p90"]].isna().all().all()
    quantiles = frame.loc[~baseline, ["p10", "p50", "p90"]]
    assert np.isfinite(quantiles).all().all()
    assert quantiles.ge(0).all().all()
    assert quantiles["p10"].le(quantiles["p50"]).all()
    assert quantiles["p50"].le(quantiles["p90"]).all()


def main():
    config = load_settings()
    dataset = json.loads((FOLDER / "dataset.json").read_text())
    choice = json.loads((FOLDER / "selected_model.json").read_text())
    manifest, paths = snapshot(dataset["namespace"])

    assert dataset["forecast_config"] == config, "Cấu hình đã đổi sau backtest"
    assert dataset["source_snapshot"] == manifest["run_id"]
    assert dataset["source_rows"] == manifest["fact_rows"]
    assert choice["source_snapshot"] == manifest["run_id"]

    # Đọc lại fact để kiểm độc lập với bảng KPI dùng lúc chuẩn bị chuỗi
    with duckdb.connect() as db:
        db.execute("SET threads=2")
        db.execute("SET memory_limit='256MB'")
        actual = db.execute(
            """
            SELECT category series_id, business_date ds, sum(quantity) y
            FROM read_parquet(?) GROUP BY category, business_date
            """,
            [paths["fact_sales_line"]],
        ).df()

    series = pd.read_parquet(FOLDER / "series.parquet")
    actual["ds"] = pd.to_datetime(actual["ds"])
    series["ds"] = pd.to_datetime(series["ds"])
    early = actual.loc[actual["ds"] <= config["selection_end"]]
    selected = (
        early.groupby("series_id")["y"]
        .sum()
        .nlargest(config["series_count"])
        .index.tolist()
    )
    assert selected == dataset["selected_series"], "Chọn sai nhóm từ Gold"

    calendar = pd.date_range(dataset["from"], dataset["to"])
    grid = pd.MultiIndex.from_product(
        [selected, calendar], names=["series_id", "ds"]
    )
    expected = actual.set_index(["series_id", "ds"]).reindex(
        grid, fill_value=0
    )
    observed = series.set_index(["series_id", "ds"]).reindex(grid)
    assert len(series) == len(grid) == dataset["rows"]
    assert not series.duplicated(["series_id", "ds"]).any()
    np.testing.assert_array_equal(observed["y"], expected["y"])

    predictions = pd.read_parquet(FOLDER / "backtest_predictions.parquet")
    forecasts = pd.read_parquet(FOLDER / "forecasts_all_models.parquet")
    scores = pd.read_csv(FOLDER / "leaderboard.csv")
    performance = pd.read_csv(FOLDER / "performance.csv")
    horizons = pd.read_csv(FOLDER / "horizon_metrics.csv")
    steps = (predictions["ds"] - predictions["cutoff"]).dt.days
    np.testing.assert_array_equal(predictions["horizon"], steps)

    for frame, future in [(predictions, False), (forecasts, True)]:
        check_grid(frame, config, selected, future=future)
        assert set(frame["source_snapshot"]) == {manifest["run_id"]}

    pinned = json.loads((ROOT / "config/models.json").read_text())
    pinned["seasonal-naive"] = {
        "model_id": "seasonal-naive-7",
        "revision": "rule-v1",
    }

    for name, metadata in pinned.items():
        for frame in [predictions, forecasts]:
            rows = frame.loc[frame["model"] == name]
            assert set(rows["model_id"]) == {metadata["model_id"]}
            assert set(rows["model_revision"]) == {metadata["revision"]}

    reconciled = predictions.merge(
        series.rename(columns={"y": "actual_y"}),
        on=["series_id", "ds"],
        validate="many_to_one",
    )
    assert len(reconciled) == len(predictions)
    np.testing.assert_array_equal(reconciled["y"], reconciled["actual_y"])

    assert len(scores) == len(MODELS) * 2
    assert not scores.duplicated(["model", "split"]).any()
    assert len(horizons) == len(MODELS) * 2 * config["horizon"]
    assert not horizons.duplicated(["model", "split", "horizon"]).any()

    # CSV phải khớp từng dự báo, tránh lẫn báo cáo cũ
    for keys, report in [
        (["model", "split"], scores),
        (["model", "split", "horizon"], horizons),
    ]:
        for key, group in predictions.groupby(keys):
            row = report

            for column, value in zip(keys, key, strict=True):
                row = row.loc[row[column] == value]

            assert len(row) == 1

            for name, value in metrics(group).items():
                saved = row.iloc[0][name]
                if value is None:
                    assert pd.isna(saved)
                else:
                    np.testing.assert_allclose(
                        saved, value, rtol=1e-6, atol=1e-5
                    )

    assert set(performance["model"]) == set(MODELS)
    assert len(performance) == len(MODELS)
    assert set(performance["source_snapshot"]) == {manifest["run_id"]}
    assert performance["peak_process_mib"].between(1, 2048).all()
    assert performance["cpu_threads"].eq(config["cpu_threads"]).all()
    assert performance["inference_median_seconds"].gt(0).all()

    # Chọn lại từ validation và số đo tài nguyên, không lấy cột test
    validation = scores.loc[scores["split"] == "validation"]
    threshold = validation["wape_pct"].min() + config["near_best_wape_points"]
    eligible = validation.loc[validation["wape_pct"] <= threshold]
    selected_row = (
        eligible.merge(performance, on="model")
        .sort_values(["peak_process_mib", "inference_median_seconds"])
        .iloc[0]
    )
    assert choice["model"] == selected_row["model"]
    assert choice["selection_uses_test"] is False

    deployed = pd.read_parquet(FOLDER / "forecast.parquet")
    wanted = forecasts.loc[forecasts["model"] == choice["model"]]
    columns = ["series_id", "ds", "p10", "p50", "p90"]
    sort_by = ["series_id", "ds"]
    pd.testing.assert_frame_equal(
        deployed[columns].sort_values(sort_by).reset_index(drop=True),
        wanted[columns].sort_values(sort_by).reset_index(drop=True),
        check_dtype=False,
    )

    result = {
        "passed": True,
        "checked_at": datetime.now(timezone.utc).isoformat(),
        "source_snapshot": manifest["run_id"],
        "source_rows": manifest["fact_rows"],
        "series_rows": len(series),
        "backtest_rows": len(predictions),
        "future_rows_all_models": len(forecasts),
        "deployed_forecast_rows": len(deployed),
        "models": MODELS,
        "selected_model": choice["model"],
        "actuals_match_gold": True,
        "schedules_and_quantiles_valid": True,
        "metrics_recomputed": True,
        "selection_uses_test": False,
        "max_model_process_mib": float(performance["peak_process_mib"].max()),
        "forecast_from": str(deployed["ds"].min().date()),
        "forecast_to": str(deployed["ds"].max().date()),
    }
    target = ROOT / "artifacts/evidence/forecast_validation.json"
    target.parent.mkdir(parents=True, exist_ok=True)
    target.write_text(json.dumps(result, ensure_ascii=False, indent=2))
    print(json.dumps(result, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
