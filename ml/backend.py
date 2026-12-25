"""Adapter chung cho baseline và ba mô hình Chronos chạy CPU"""

import json
import os
import sys
from pathlib import Path

import pandas as pd


ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from ml.common import seasonal_naive


def load_model(name, threads=2):
    if name == "seasonal-naive":
        return None, {"model_id": "seasonal-naive-7", "revision": "rule-v1"}

    os.environ["HF_HOME"] = str(ROOT / "artifacts/models")
    os.environ["HF_HUB_DISABLE_XET"] = "1"
    os.environ["TOKENIZERS_PARALLELISM"] = "false"

    import torch
    from chronos import BaseChronosPipeline

    torch.set_num_threads(threads)
    torch.set_num_interop_threads(1)
    torch.manual_seed(42)

    models = json.loads((ROOT / "config/models.json").read_text())
    metadata = models[name]

    pipeline = BaseChronosPipeline.from_pretrained(
        metadata["model_id"],
        revision=metadata["revision"],
        device_map="cpu",
        dtype=torch.float32,
        local_files_only=True,
    )

    return pipeline, metadata


def predict(pipeline, context, horizon=7, batch_size=2, context_days=112):
    if pipeline is None:
        return seasonal_naive(context, horizon)

    import torch

    with torch.inference_mode():
        result = pipeline.predict_df(
            context,
            id_column="series_id",
            timestamp_column="ds",
            target="y",
            prediction_length=horizon,
            quantile_levels=[0.1, 0.5, 0.9],
            batch_size=batch_size,
            context_length=context_days,
            cross_learning=False,
            freq="D",
        )

    result = result.rename(columns={"0.1": "p10", "0.5": "p50", "0.9": "p90"})
    result = result[["series_id", "ds", "p10", "p50", "p90"]].copy()
    result["ds"] = pd.to_datetime(result["ds"])
    result[["p10", "p50", "p90"]] = result[["p10", "p50", "p90"]].clip(lower=0)

    assert (result["p10"] <= result["p50"]).all()
    assert (result["p50"] <= result["p90"]).all()

    return result
