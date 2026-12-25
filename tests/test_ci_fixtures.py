"""Fixture phải giữ đúng quan hệ đơn hàng với khách và cửa hàng"""

import pandas as pd

from scripts.ci_integration import fixtures


def test_one_order_has_one_customer_and_one_store(tmp_path):
    rows = pd.DataFrame(fixtures(tmp_path))
    attributes = rows.groupby("OrderKey")[
        ["CustomerKey", "StoreKey"]
    ].nunique()

    assert (attributes == 1).all().all()
    assert not rows.duplicated(["OrderKey", "LineNumber"]).any()
