"""Chặn rò rỉ thời gian và đầu ra thiếu ngày hoặc đảo phân vị"""

from copy import deepcopy

import numpy as np
import pandas as pd
import pytest

from ml.settings import (
    check_forecast_cutoff,
    load_settings,
    validate_settings,
)
from scripts.validate_forecasting import MODELS, check_grid


def test_validation_labels_cannot_overlap_test():
    config = deepcopy(load_settings())
    config["test_cutoffs"][0] = "2024-05-31"

    with pytest.raises(ValueError, match="Validation chưa kết thúc"):
        validate_settings(config)


def test_series_selection_cannot_use_validation_future():
    config = deepcopy(load_settings())
    config["selection_end"] = "2024-05-06"

    with pytest.raises(ValueError, match="Chọn nhóm hàng"):
        validate_settings(config)


def test_forecast_cannot_precede_model_selection():
    config = load_settings()

    with pytest.raises(ValueError, match="dữ liệu đã dùng để chọn model"):
        check_forecast_cutoff(config, "2024-05-31", "2024-06-30", 7)

    check_forecast_cutoff(config, "2024-06-02", "2024-06-30", 7)


def test_cpu_budget_rejects_too_many_threads():
    config = deepcopy(load_settings())
    config["cpu_threads"] = 8

    with pytest.raises(ValueError, match="cpu_threads"):
        validate_settings(config)


def future_fixture():
    config = deepcopy(load_settings())
    config["horizon"] = 2
    rows = []

    for model in MODELS:
        for step in [1, 2]:
            baseline = model == "seasonal-naive"
            rows.append(
                {
                    "model": model,
                    "series_id": "A",
                    "cutoff": pd.Timestamp("2024-06-30"),
                    "ds": pd.Timestamp("2024-06-30") + pd.Timedelta(days=step),
                    "p10": np.nan if baseline else 8,
                    "p50": 10,
                    "p90": np.nan if baseline else 12,
                }
            )

    return config, pd.DataFrame(rows)


def test_missing_forecast_day_is_rejected():
    config, frame = future_fixture()
    check_grid(frame, config, ["A"], future=True)

    with pytest.raises(AssertionError, match="Thiếu/thừa"):
        check_grid(frame.iloc[:-1], config, ["A"], future=True)


def test_reversed_quantiles_are_rejected():
    config, frame = future_fixture()
    frame.loc[frame["model"] == "chronos-3-mini", "p10"] = 15

    with pytest.raises(AssertionError):
        check_grid(frame, config, ["A"], future=True)
