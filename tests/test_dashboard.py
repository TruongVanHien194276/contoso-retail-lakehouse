import datetime as dt
from pathlib import Path

import pandas as pd
import pytest
from streamlit.testing.v1 import AppTest

from dashboard.data import filter_fact, indicators, read_fact, snapshot


def test_weighted_margin():
    frame = pd.DataFrame(
        {
            "quantity": [1, 1],
            "revenue_usd": [100, 900],
            "gross_profit_usd": [90, 90],
            "lead_days": [0, 10],
        }
    )

    result = indicators(frame)

    assert result["margin"] == pytest.approx(0.18)

    assert result["p90_days"] == pytest.approx(9)


def test_empty_channel_selection():
    frame = pd.DataFrame(
        {
            "business_date": [dt.date(2024, 1, 1)],
            "channel": ["Online"],
        }
    )

    result = filter_fact(frame, dt.date(2024, 1, 1), dt.date(2024, 1, 31), [])

    assert result.empty


@pytest.mark.integration
def test_export_reconciles():
    manifest, paths = snapshot()

    assert manifest["source_period"] == {
        "from": "2024-01-01",
        "to": "2024-01-31",
    }

    assert manifest["fact_rows"] == 41583

    assert manifest["delta_versions"]["fact_sales_line"] >= 0

    assert manifest["application_id"]

    frame = read_fact(paths["fact_sales_line"])

    assert len(frame) == 41583

    assert indicators(frame)["revenue_usd"] == pytest.approx(
        34734071.2966, abs=0.0001
    )


@pytest.mark.integration
def test_streamlit_pages():
    path = Path(__file__).resolve().parents[1] / "dashboard/app.py"

    app = AppTest.from_file(path).run(timeout=30)

    assert not app.exception

    for name in [
        "Bán hàng",
        "Xu hướng",
        "Sản phẩm",
        "Khách hàng",
        "Thị trường",
        "Chiết khấu",
        "Biên lãi",
        "Giao hàng",
        "Chất lượng dữ liệu",
    ]:
        app.sidebar.selectbox[0].select(name).run(timeout=30)

        assert not app.exception, name

    app.date_input[0].set_value((dt.date(2024, 1, 1), dt.date(2024, 1, 1)))
    app.multiselect[0].set_value(["Online"]).run(timeout=30)

    for name in [
        "Xu hướng",
        "Sản phẩm",
        "Khách hàng",
        "Thị trường",
        "Chiết khấu",
    ]:
        app.sidebar.selectbox[0].select(name).run(timeout=30)

        assert not app.exception, f"Một ngày / Online: {name}"

    app.multiselect[0].set_value([]).run(timeout=30)

    assert not app.exception

    assert app.info

    for name in ["Vận hành CDC", "Dự báo & mô hình"]:
        app.sidebar.selectbox[0].select(name).run(timeout=30)

        assert not app.exception, name
