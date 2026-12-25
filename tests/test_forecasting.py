"""Kiểm rò rỉ tương lai, baseline và mẫu số của sai số"""

import numpy as np
import pandas as pd
import pytest

from ml.common import context_at, metrics, seasonal_naive


def test_future_spike_cannot_enter_context():
    frame = pd.DataFrame(
        {
            "series_id": ["A"] * 9,
            "ds": pd.date_range("2024-01-01", periods=9),
            "y": [1, 2, 3, 4, 5, 6, 7, 1000000, 1000000],
        }
    )

    context = context_at(frame, "2024-01-07")
    result = seasonal_naive(context)

    assert len(context) == 7
    assert result["p50"].tolist() == [1, 2, 3, 4, 5, 6, 7]
    assert result["ds"].min() == pd.Timestamp("2024-01-08")
    assert result["p10"].isna().all()


def test_probabilistic_metrics_and_bias_sign():
    result = metrics(
        pd.DataFrame({"y": [10], "p10": [8], "p50": [9], "p90": [12]})
    )

    assert result["mae"] == 1
    assert result["rmse"] == 1
    assert result["wape_pct"] == 10
    assert result["bias_pct"] == -10
    assert result["coverage80_pct"] == 100
    assert result["mean_pinball"] == pytest.approx(0.3)


def test_zero_actuals_do_not_produce_infinite_wape():
    result = metrics(
        pd.DataFrame({"y": [0], "p50": [2], "p10": [np.nan], "p90": [np.nan]})
    )

    assert result["wape_pct"] is None
    assert result["mae"] == 2
    assert result["coverage80_pct"] is None


def test_context_window_is_applied_per_series():
    dates = pd.date_range("2024-01-01", periods=150)
    frame = pd.DataFrame(
        {
            "series_id": ["A"] * 150 + ["B"] * 150,
            "ds": list(dates) * 2,
            "y": [1.0] * 300,
        }
    )

    context = context_at(frame, dates[-1], window=112)

    assert context.groupby("series_id").size().to_dict() == {
        "A": 112,
        "B": 112,
    }
