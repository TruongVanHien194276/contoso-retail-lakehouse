"""Lấy chuỗi dự báo từ bản Gold sáu tháng đã đối soát"""

import argparse
import json
import sys
from pathlib import Path

import duckdb
import pandas as pd


ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from dashboard.data import snapshot
from ml.settings import load_settings


def prepare(namespace):
    config = load_settings()
    manifest, paths = snapshot(namespace)

    expected = sum(
        json.loads(
            (ROOT / f"artifacts/profile/2024-{month:02d}.json").read_text()
        )["rows"]
        for month in range(1, 7)
    )

    assert manifest["fact_rows"] == expected
    assert manifest["source_period"] == {
        "from": "2024-01-01",
        "to": "2024-06-30",
    }

    with duckdb.connect() as db:
        db.execute("SET threads=2")
        db.execute("SET memory_limit='256MB'")

        frame = db.execute(
            """
            SELECT category series_id, business_date ds, sum(quantity) y
            FROM read_parquet(?) GROUP BY category, business_date
            ORDER BY category, business_date
            """,
            [paths["daily_category_sales"]],
        ).df()

        days = db.execute(
            "SELECT DISTINCT business_date FROM read_parquet(?)",
            [paths["fact_sales_line"]],
        ).df()["business_date"]

    calendar = pd.date_range("2024-01-01", "2024-06-30")
    assert set(pd.to_datetime(days)) == set(calendar), "Thiếu ngày Gold"

    frame["ds"] = pd.to_datetime(frame["ds"])
    early = frame.loc[frame["ds"] <= config["selection_end"]]
    selected = (
        early.groupby("series_id")["y"]
        .sum()
        .nlargest(config["series_count"])
        .index.tolist()
    )

    # Chỉ điền 0 sau khi đã kiểm đủ ngày ở fact
    grid = pd.MultiIndex.from_product(
        [selected, calendar], names=["series_id", "ds"]
    )
    series = (
        frame.set_index(["series_id", "ds"])
        .reindex(grid, fill_value=0)
        .reset_index()
    )
    series["y"] = series["y"].astype("float32")

    folder = ROOT / "artifacts/ml"
    folder.mkdir(parents=True, exist_ok=True)
    series.to_parquet(folder / "series.parquet", index=False)

    metadata = {
        "namespace": namespace,
        "source_snapshot": manifest["run_id"],
        "source_rows": expected,
        "days": len(calendar),
        "selected_series": selected,
        "selection_end": config["selection_end"],
        "selection_rule": (
            f"Top {config['series_count']} theo số lượng "
            f"đến hết {config['selection_end']}"
        ),
        "rows": len(series),
        "forecast_config": config,
        "from": "2024-01-01",
        "to": "2024-06-30",
    }
    (folder / "dataset.json").write_text(json.dumps(metadata, indent=2))

    return metadata


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--namespace", default="history")
    args = parser.parse_args()
    print(json.dumps(prepare(args.namespace), indent=2))
