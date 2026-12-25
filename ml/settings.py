"""Đọc cấu hình và chặn lịch đánh giá bị chồng ngày"""

from pathlib import Path

import pandas as pd
import yaml


ROOT = Path(__file__).resolve().parents[1]


def validate_settings(config):
    limits = {
        "horizon": (1, 7),
        "context_days": (7, 112),
        "cpu_threads": (1, 2),
        "batch_size": (1, 2),
        "series_count": (1, 5),
    }

    for key, (minimum, maximum) in limits.items():
        value = config[key]

        if type(value) is not int or not minimum <= value <= maximum:
            raise ValueError(f"{key} cần nằm trong {minimum}–{maximum}")

    tolerance = config["near_best_wape_points"]

    if not 0 <= tolerance <= 5:
        raise ValueError("Ngưỡng chọn model cần nằm trong 0–5 điểm % WAPE")

    horizon = pd.Timedelta(days=config["horizon"])
    validation = pd.to_datetime(config["validation_cutoffs"])
    test = pd.to_datetime(config["test_cutoffs"])

    for name, cutoffs in [("validation", validation), ("test", test)]:
        if not len(cutoffs) or cutoffs.hasnans:
            raise ValueError(f"Lịch {name} trống hoặc có ngày sai")

        if not cutoffs.is_unique or not cutoffs.is_monotonic_increasing:
            raise ValueError(f"Lịch {name} cần tăng dần và không trùng")

        if any(
            (right - left) < horizon
            for left, right in zip(cutoffs[:-1], cutoffs[1:])
        ):
            raise ValueError(f"Các cửa sổ {name} đang chồng ngày")

    if pd.Timestamp(config["selection_end"]) > validation[0]:
        raise ValueError(
            "Chọn nhóm hàng phải xong trước khi dự báo validation"
        )

    if validation[-1] + horizon > test[0]:
        raise ValueError("Validation chưa kết thúc khi bắt đầu test")

    if test[-1] + horizon > pd.Timestamp(config["final_cutoff"]):
        raise ValueError("Cutoff cuối phải nằm sau toàn bộ kỳ test")

    return config


def load_settings():
    config = yaml.safe_load((ROOT / "config/forecast.yml").read_text())

    return validate_settings(config)


def check_forecast_cutoff(config, cutoff, last_observed, horizon):
    cutoff = pd.Timestamp(cutoff)
    validation_end = pd.Timestamp(config["validation_cutoffs"][-1])
    validation_end += pd.Timedelta(days=config["horizon"])

    if cutoff < validation_end:
        raise ValueError("Cutoff sớm hơn dữ liệu đã dùng để chọn model")

    if cutoff > pd.Timestamp(last_observed):
        raise ValueError("Cutoff vượt ngày cuối đã quan sát")

    if not 1 <= horizon <= config["horizon"]:
        raise ValueError("Horizon vượt giới hạn trong config/forecast.yml")
