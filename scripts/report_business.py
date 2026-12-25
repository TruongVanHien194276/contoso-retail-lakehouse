"""Xuất các bảng phân tích và chỉ số để đối chiếu với dashboard"""

import argparse
import json
import sys
from pathlib import Path


ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from dashboard.business import (
    basket_metrics,
    concentration,
    customer_summary,
    daily_summary,
    delivery_service,
    discount_rows,
    discount_scenario,
    discount_summary,
    geography_summary,
    product_summary,
)
from dashboard.data import indicators, read_fact, snapshot


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--namespace", default="core")
    args = parser.parse_args()

    if not args.namespace.replace("_", "").isalnum():
        parser.error("Namespace chỉ dùng chữ, số và gạch dưới")

    manifest, paths = snapshot(args.namespace)
    frame = read_fact(paths["fact_sales_line"])

    start = frame["business_date"].min()
    end = frame["business_date"].max()
    customers = customer_summary(frame, end)
    products = product_summary(frame)
    rows = discount_rows(frame)

    tables = {
        "daily": daily_summary(frame, start, end),
        "customers": customers,
        "products_abc": products,
        "geography": geography_summary(frame),
        "discounts": discount_summary(frame),
        "delivery_threshold_3d": delivery_service(frame, 3),
    }

    folder = ROOT / "artifacts/business" / args.namespace / manifest["run_id"]
    folder.mkdir(parents=True, exist_ok=True)

    for name, table in tables.items():
        table.to_csv(folder / f"{name}.csv", index=False, encoding="utf-8-sig")

    report = {
        "namespace": args.namespace,
        "snapshot": manifest["run_id"],
        "from": str(start),
        "to": str(end),
        "kpi": indicators(frame),
        "basket": basket_metrics(frame),
        "customers": concentration(customers),
        "products": {
            "count": len(products),
            "required_for_80pct": int(
                products.loc[products["cumulative_share"] >= 0.8, "rank"].iloc[
                    0
                ]
            ),
            "top30_revenue_share": float(
                products.head(30)["revenue_share"].sum()
            ),
        },
        "discount": {
            "listed_usd": float(rows["list_revenue"].sum()),
            "discount_usd": float(rows["discount_usd"].sum()),
            "weighted_rate": float(
                rows["discount_usd"].sum() / rows["list_revenue"].sum()
            ),
        },
        "scenario_reduce_discount_1pp": discount_scenario(frame, 1),
        "tables": str(folder.relative_to(ROOT)),
    }

    target = ROOT / "artifacts/evidence/business_expanded.json"
    target.parent.mkdir(parents=True, exist_ok=True)
    target.write_text(json.dumps(report, indent=2))

    print(json.dumps(report, indent=2))


if __name__ == "__main__":
    main()
