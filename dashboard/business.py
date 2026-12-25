"""Tính chỉ số theo đúng đơn, khách hàng và sản phẩm"""

import math

import pandas as pd


def divide(numerator, denominator):
    if isinstance(denominator, pd.Series):
        return numerator / denominator.replace(0, float("nan"))

    return numerator / denominator if denominator else None


def order_summary(frame):
    # Một đơn nhiều dòng vẫn chỉ tính một lần trong AOV
    return frame.groupby("order_key", as_index=False).agg(
        business_date=("business_date", "first"),
        customer_key=("customer_key", "first"),
        channel=("channel", "first"),
        revenue_usd=("revenue_usd", "sum"),
        gross_profit_usd=("gross_profit_usd", "sum"),
        quantity=("quantity", "sum"),
        line_count=("line_number", "count"),
    )


def basket_metrics(frame):
    orders = frame["order_key"].nunique()

    return {
        "orders": int(orders),
        "customers": int(frame["customer_key"].nunique()),
        "aov": divide(frame["revenue_usd"].sum(), orders),
        "units_per_order": divide(frame["quantity"].sum(), orders),
    }


def daily_summary(frame, start, end):
    result = frame.groupby("business_date").agg(
        revenue_usd=("revenue_usd", "sum"),
        gross_profit_usd=("gross_profit_usd", "sum"),
        orders=("order_key", "nunique"),
        quantity=("quantity", "sum"),
    )

    result.index = pd.to_datetime(result.index)

    # Lịch đủ ngày giúp thứ không bán hàng vẫn có mẫu số
    calendar = pd.date_range(start, end, name="business_date")
    result = result.reindex(calendar, fill_value=0)

    result["aov"] = divide(result["revenue_usd"], result["orders"])
    result["ma7"] = result["revenue_usd"].rolling(7, min_periods=7).mean()

    return result.reset_index()


def customer_summary(frame, as_of):
    result = frame.groupby("customer_key", as_index=False).agg(
        last_order=("business_date", "max"),
        orders=("order_key", "nunique"),
        revenue_usd=("revenue_usd", "sum"),
        quantity=("quantity", "sum"),
    )

    result["recency_days"] = (
        pd.Timestamp(as_of) - pd.to_datetime(result["last_order"])
    ).dt.days

    result["aov"] = divide(result["revenue_usd"], result["orders"])

    threshold = result["revenue_usd"].quantile(0.9)
    result["segment"] = "Một đơn trong kỳ"
    result.loc[result["orders"] >= 2, "segment"] = "Mua lặp lại trong kỳ"
    result.loc[result["revenue_usd"] >= threshold, "segment"] = (
        "Chi tiêu từ P90 trở lên"
    )

    return result


def concentration(customers):
    ordered = customers.sort_values("revenue_usd", ascending=False)
    top_count = max(1, math.ceil(len(ordered) * 0.1))
    total = ordered["revenue_usd"].sum()

    return {
        "top_count": top_count,
        "top_share": divide(
            ordered.head(top_count)["revenue_usd"].sum(), total
        ),
        "repeat_share": float((customers["orders"] >= 2).mean()),
    }


def product_summary(frame):
    result = frame.groupby(
        ["product_key", "product_name", "category", "brand"],
        as_index=False,
        dropna=False,
    ).agg(
        revenue_usd=("revenue_usd", "sum"),
        gross_profit_usd=("gross_profit_usd", "sum"),
        quantity=("quantity", "sum"),
        orders=("order_key", "nunique"),
    )

    result = result.sort_values(
        ["revenue_usd", "product_key"], ascending=[False, True]
    ).reset_index(drop=True)

    result["margin"] = divide(
        result["gross_profit_usd"], result["revenue_usd"]
    )
    result["revenue_share"] = divide(
        result["revenue_usd"], result["revenue_usd"].sum()
    )
    result["cumulative_share"] = result["revenue_share"].cumsum()
    result["rank"] = range(1, len(result) + 1)

    # Sản phẩm chạm ngưỡng vẫn thuộc nhóm vừa cộng đủ ngưỡng
    previous = result["cumulative_share"].shift(fill_value=0).round(12)
    result["abc"] = "C"
    result.loc[previous < 0.95, "abc"] = "B"
    result.loc[previous < 0.8, "abc"] = "A"

    return result


def geography_summary(frame):
    data = frame.assign(
        online_revenue=frame["revenue_usd"].where(
            frame["channel"] == "Online", 0
        )
    )

    result = data.groupby("customer_country", as_index=False).agg(
        revenue_usd=("revenue_usd", "sum"),
        gross_profit_usd=("gross_profit_usd", "sum"),
        online_revenue=("online_revenue", "sum"),
        orders=("order_key", "nunique"),
        customers=("customer_key", "nunique"),
        p90_days=("lead_days", lambda values: values.quantile(0.9)),
    )

    result["margin"] = divide(
        result["gross_profit_usd"], result["revenue_usd"]
    )
    result["online_share"] = divide(
        result["online_revenue"], result["revenue_usd"]
    )
    result["aov"] = divide(result["revenue_usd"], result["orders"])

    return result.sort_values("revenue_usd", ascending=False)


def discount_rows(frame):
    result = frame.copy()

    # Giữ 4 số thập phân như Gold, tránh sai số float thành giảm giá giả
    result["list_revenue"] = (result["quantity"] * result["unit_price"]).round(
        4
    )
    result["discount_usd"] = (
        result["list_revenue"] - result["revenue_usd"]
    ).round(4)
    result["discount_rate"] = divide(
        result["unit_price"] - result["net_price"], result["unit_price"]
    )
    result["line_margin"] = divide(
        result["gross_profit_usd"], result["revenue_usd"]
    )

    result["discount_band"] = (
        pd.cut(
            result["discount_rate"].round(8),
            bins=[-float("inf"), -1e-8, 1e-8, 0.05, 0.1, 0.2, float("inf")],
            labels=[
                "Giá cao hơn niêm yết",
                "0%",
                "0–5%",
                "5–10%",
                "10–20%",
                ">20%",
            ],
        )
        .cat.add_categories(["Thiếu giá niêm yết"])
        .fillna("Thiếu giá niêm yết")
    )

    return result


def discount_summary(frame):
    data = discount_rows(frame)

    result = data.groupby("discount_band", as_index=False, observed=True).agg(
        line_count=("line_number", "count"),
        quantity=("quantity", "sum"),
        revenue_usd=("revenue_usd", "sum"),
        gross_profit_usd=("gross_profit_usd", "sum"),
        list_revenue=("list_revenue", "sum"),
        discount_usd=("discount_usd", "sum"),
    )

    result["weighted_discount"] = divide(
        result["discount_usd"], result["list_revenue"]
    )
    result["margin"] = divide(
        result["gross_profit_usd"], result["revenue_usd"]
    )
    result["revenue_per_unit"] = divide(
        result["revenue_usd"], result["quantity"]
    )

    return result


def discount_scenario(frame, percentage_points):
    rows = discount_rows(frame)

    available = rows["discount_usd"].clip(lower=0)
    reduction = rows["list_revenue"] * percentage_points / 100

    # Không giảm chiết khấu quá mức đang áp dụng trên từng dòng
    recovered = available.where(available < reduction, reduction).sum()
    revenue = rows["revenue_usd"].sum() + recovered
    profit = rows["gross_profit_usd"].sum() + recovered

    return {
        "recovered_usd": float(recovered),
        "revenue_usd": float(revenue),
        "gross_profit_usd": float(profit),
        "margin": divide(profit, revenue),
    }


def delivery_service(frame, threshold):
    orders = frame.groupby(["order_key", "channel"], as_index=False).agg(
        lead_days=("lead_days", "max"),
        revenue_usd=("revenue_usd", "sum"),
    )

    orders["late"] = orders["lead_days"] > threshold
    orders["late_revenue"] = orders["revenue_usd"].where(orders["late"], 0)

    summary = orders.groupby("channel", as_index=False).agg(
        orders=("order_key", "count"),
        late_orders=("late", "sum"),
        late_revenue=("late_revenue", "sum"),
    )

    summary["late_rate"] = divide(summary["late_orders"], summary["orders"])

    return summary
