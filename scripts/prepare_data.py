"""Cắt CSV theo tháng và ghi số đo nguồn để đối chiếu Silver"""

import argparse
import csv
import hashlib
import json
from pathlib import Path

import duckdb


def main():
    parser = argparse.ArgumentParser()

    parser.add_argument("--month", default="2024-01")

    args = parser.parse_args()

    root = Path(__file__).resolve().parents[1]

    source = root / "data/raw/D/sales.csv"

    output = root / "data/replay" / args.month

    output.mkdir(parents=True, exist_ok=True)

    target = output / "sales.csv"

    # Đọc từng dòng để file lớn không chiếm hết RAM
    with source.open(encoding="utf-8-sig", newline="") as src:
        reader = csv.DictReader(src)

        with target.with_suffix(".tmp").open("w", newline="") as dst:
            writer = csv.DictWriter(dst, fieldnames=reader.fieldnames)

            writer.writeheader()

            for row in reader:
                if row["OrderDate"].startswith(args.month):
                    writer.writerow(row)

    target.with_suffix(".tmp").replace(target)

    replay_dir = output / "source/D"

    replay_dir.mkdir(parents=True, exist_ok=True)

    replay_file = replay_dir / "sales.csv"

    if not replay_file.exists():
        replay_file.symlink_to("../../sales.csv")

    db = duckdb.connect()

    db.execute("SET threads=2")

    db.execute("SET memory_limit='512MB'")

    db.read_csv(str(target)).create_view("sales")

    metrics = (
        db.execute("""
        SELECT count(*) AS rows,
               count(DISTINCT (OrderKey, LineNumber)) AS distinct_keys,
               min(OrderDate)::VARCHAR AS first_date,
               max(OrderDate)::VARCHAR AS last_date,
               sum(Quantity)::BIGINT AS quantity,
               sum(
                   CAST(Quantity AS DECIMAL(18,4))
                   * CAST(NetPrice AS DECIMAL(18,4))
               )::VARCHAR AS net_local,
               count(*) FILTER (WHERE Quantity <= 0) AS invalid_quantity,
               count(*) FILTER (
                   WHERE DeliveryDate < OrderDate
               ) AS invalid_dates,
               count(*) FILTER (
                   WHERE NetPrice < 0 OR UnitPrice < 0 OR UnitCost < 0
               ) AS invalid_price
        FROM sales
    """)
        .fetchdf()
        .to_dict("records")[0]
    )

    sha = hashlib.sha256()

    with source.open("rb") as stream:
        for block in iter(lambda: stream.read(1024 * 1024), b""):
            sha.update(block)

    metrics["source_sha256"] = sha.hexdigest()

    metrics["source"] = "SQLBI Contoso Data Generator V2, csv-1m, MIT"

    metrics["grain"] = "one order line"

    metrics["business_key"] = ["OrderKey", "LineNumber"]

    metrics["event_time"] = "OrderDate"

    metrics["null_counts"] = {
        column: db.execute(
            f'SELECT count(*) FROM sales WHERE "{column}" IS NULL'
        ).fetchone()[0]
        for column in db.sql("DESCRIBE sales").fetchdf()["column_name"]
    }

    folder = root / "artifacts/profile"

    folder.mkdir(parents=True, exist_ok=True)

    (folder / f"{args.month}.json").write_text(
        json.dumps(metrics, indent=2, default=str)
    )

    monthly = folder / args.month
    monthly.mkdir(parents=True, exist_ok=True)

    daily = db.execute(
        "SELECT OrderDate, count(*) AS rows FROM sales GROUP BY ALL ORDER BY 1"
    ).fetchdf()

    currencies = db.execute(
        "SELECT CurrencyCode, count(*) AS rows FROM sales GROUP BY ALL"
    ).fetchdf()

    daily.to_csv(monthly / "daily_counts.csv", index=False)
    currencies.to_csv(monthly / "currency_counts.csv", index=False)

    if args.month == "2024-01":
        daily.to_csv(folder / "daily_counts.csv", index=False)
        currencies.to_csv(folder / "currency_counts.csv", index=False)

    print(json.dumps(metrics, indent=2, default=str))


if __name__ == "__main__":
    main()
