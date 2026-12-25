"""Fact chuẩn chỉ giữ khóa dimension, khóa dòng hàng và các số đo"""

STAR_FIELDS = [
    "order_key",
    "line_number",
    "order_date_key",
    "delivery_date_key",
    "product_key",
    "store_key",
    "customer_key",
    "quantity",
    "unit_price",
    "net_price",
    "unit_cost",
    "currency_code",
    "exchange_rate",
    "revenue_usd",
    "cost_usd",
    "gross_profit_usd",
]


def publish_star(frame, root):
    (
        frame.select(*STAR_FIELDS)
        .coalesce(1)
        .write.format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .save(f"{root}/gold/fact_sales_star")
    )
