"""Kiểm các mẫu số dễ tính sai khi chuyển từ dòng hàng sang đơn"""

import datetime as dt

import pandas as pd
import pytest

from dashboard.business import (
    basket_metrics,
    customer_summary,
    daily_summary,
    delivery_service,
    discount_scenario,
    discount_rows,
    discount_summary,
    product_summary,
)


def sample():
    return pd.DataFrame(
        {
            "business_date": pd.to_datetime(
                ["2024-01-01", "2024-01-01", "2024-01-03"]
            ),
            "order_key": [10, 10, 20],
            "line_number": [1, 2, 1],
            "customer_key": [7, 7, 7],
            "product_key": [1, 2, 3],
            "product_name": ["A", "B", "C"],
            "category": ["X", "X", "Y"],
            "brand": ["H", "H", "H"],
            "quantity": [1, 1, 1],
            "revenue_usd": [80.0, 15.0, 5.0],
            "gross_profit_usd": [40.0, 3.0, 1.0],
        }
    )


def test_aov_counts_orders_instead_of_lines():
    result = basket_metrics(sample())

    assert result["orders"] == 2
    assert result["aov"] == 50
    assert result["units_per_order"] == 1.5


def test_customer_frequency_and_recency():
    result = customer_summary(sample(), dt.date(2024, 1, 10)).iloc[0]

    assert result["orders"] == 2
    assert result["recency_days"] == 7
    assert result["revenue_usd"] == 100


def test_abc_boundaries_do_not_move_due_to_float_rounding():
    result = product_summary(sample())

    assert result["abc"].tolist() == ["A", "B", "C"]
    assert result["cumulative_share"].iloc[-1] == pytest.approx(1)


def test_calendar_keeps_days_without_sales():
    result = daily_summary(sample(), "2024-01-01", "2024-01-03")

    assert len(result) == 3
    assert result["revenue_usd"].tolist() == [95, 0, 5]
    assert pd.isna(result["aov"].iloc[1])
    assert result["ma7"].isna().all()


def test_discount_is_weighted_by_listed_value():
    frame = pd.DataFrame(
        {
            "line_number": [1, 2],
            "quantity": [1, 9],
            "unit_price": [100.0, 100.0],
            "net_price": [50.0, 100.0],
            "revenue_usd": [50.0, 900.0],
            "gross_profit_usd": [10.0, 450.0],
        }
    )

    result = discount_summary(frame)
    listed = result["list_revenue"].sum()
    discount = result["discount_usd"].sum()

    assert discount / listed == pytest.approx(0.05)
    assert listed - discount == pytest.approx(950)
    assert result["gross_profit_usd"].sum() / 950 == pytest.approx(460 / 950)


def test_discount_scenario_cannot_remove_more_than_current_discount():
    frame = pd.DataFrame(
        {
            "quantity": [2],
            "unit_price": [100.0],
            "net_price": [90.0],
            "revenue_usd": [180.0],
            "gross_profit_usd": [80.0],
        }
    )

    small = discount_scenario(frame, 1)
    maximum = discount_scenario(frame, 100)

    assert small["recovered_usd"] == 2
    assert maximum["recovered_usd"] == 20
    assert maximum["gross_profit_usd"] == 100


def test_delivery_threshold_counts_orders_and_uses_last_line():
    frame = sample().assign(channel="Online", lead_days=[1, 5, 2])

    result = delivery_service(frame, 3).iloc[0]

    assert result["orders"] == 2
    assert result["late_orders"] == 1
    assert result["late_rate"] == 0.5
    assert result["late_revenue"] == 95


def test_float_noise_does_not_create_a_discount():
    frame = pd.DataFrame(
        {
            "quantity": [3],
            "unit_price": [18.89],
            "net_price": [18.89],
            "revenue_usd": [56.67],
            "gross_profit_usd": [20.0],
        }
    )

    result = discount_rows(frame).iloc[0]

    assert result["discount_usd"] == 0
    assert result["discount_band"] == "0%"
