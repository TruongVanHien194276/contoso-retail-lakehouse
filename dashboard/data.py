"""Đọc bản xuất đã công bố và tính chỉ số theo bộ lọc"""

import json
from pathlib import Path

import duckdb
import pandas as pd


ROOT = Path(__file__).resolve().parents[1]


def snapshot(namespace="core"):
    folder = ROOT / "data/exports" / namespace

    manifest = json.loads((folder / "manifest.json").read_text())

    paths = {
        name: str(folder / relative / "*.parquet")
        for name, relative in manifest["tables"].items()
    }

    return manifest, paths


def read_fact(path):
    with duckdb.connect() as db:
        db.execute("SET threads=2")

        db.execute("SET memory_limit='256MB'")

        query = """
            SELECT business_date, channel, category, store_name,
                   quantity, revenue_usd, gross_profit_usd, lead_days,
                   currency_code, revenue_local, order_key, line_number,
                   customer_key, product_key, product_name, brand,
                   customer_country, store_country, unit_price,
                   net_price, unit_cost, cost_usd
            FROM read_parquet(?)
        """

        return db.execute(query, [path]).df()


def filter_fact(frame, start, end, channels):
    days = pd.to_datetime(frame["business_date"]).dt.date

    selected = days.between(start, end)

    selected &= frame["channel"].isin(channels)

    return frame.loc[selected].copy()


def indicators(frame):
    revenue = float(frame["revenue_usd"].sum())

    profit = float(frame["gross_profit_usd"].sum())

    return {
        "rows": len(frame),
        "quantity": int(frame["quantity"].sum()),
        "revenue_usd": revenue,
        "gross_profit_usd": profit,
        "margin": profit / revenue if revenue else None,
        "p50_days": float(frame["lead_days"].median()) if len(frame) else None,
        "p90_days": float(frame["lead_days"].quantile(0.9))
        if len(frame)
        else None,
    }
