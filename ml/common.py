"""Chuẩn bị cửa sổ quá khứ và tính sai số dự báo"""

import numpy as np
import pandas as pd


def context_at(series, cutoff, window=112):
    cutoff = pd.Timestamp(cutoff)

    return (
        series.loc[series["ds"] <= cutoff, ["series_id", "ds", "y"]]
        .sort_values(["series_id", "ds"])
        .groupby("series_id", group_keys=False)
        .tail(window)
        .reset_index(drop=True)
    )


def seasonal_naive(context, horizon=7):
    rows = []

    for name, group in context.groupby("series_id"):
        history = group.sort_values("ds")
        assert len(history) >= 7, "Cần ít nhất 7 ngày quá khứ"

        last_week = history.tail(7)["y"].to_numpy()
        cutoff = history["ds"].max()

        for step in range(1, horizon + 1):
            rows.append(
                {
                    "series_id": name,
                    "ds": cutoff + pd.Timedelta(days=step),
                    "p50": float(last_week[(step - 1) % 7]),
                    "p10": np.nan,
                    "p90": np.nan,
                }
            )

    return pd.DataFrame(rows)


def metrics(predictions):
    actual = predictions["y"].to_numpy(dtype=float)
    point = predictions["p50"].to_numpy(dtype=float)
    error = point - actual
    denominator = np.abs(actual).sum()

    result = {
        "mae": float(np.abs(error).mean()),
        "rmse": float(np.sqrt(np.square(error).mean())),
        "wape_pct": float(np.abs(error).sum() / denominator * 100)
        if denominator
        else None,
        "bias_pct": float(error.sum() / denominator * 100)
        if denominator
        else None,
        "coverage80_pct": None,
        "mean_pinball": None,
        "mean_interval_width": None,
        "samples": len(predictions),
    }

    probabilistic = predictions.dropna(subset=["p10", "p50", "p90"])

    if len(probabilistic) == len(predictions):
        inside = (predictions["y"] >= predictions["p10"]) & (
            predictions["y"] <= predictions["p90"]
        )
        losses = []

        for quantile, column in [(0.1, "p10"), (0.5, "p50"), (0.9, "p90")]:
            residual = predictions["y"] - predictions[column]
            losses.append(
                np.maximum(quantile * residual, (quantile - 1) * residual)
            )

        result.update(
            coverage80_pct=float(inside.mean() * 100),
            mean_pinball=float(np.mean(losses)),
            mean_interval_width=float(
                (predictions["p90"] - predictions["p10"]).mean()
            ),
        )

    return result
