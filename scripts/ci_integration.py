"""Fixture nhỏ đi qua Kafka → Bronze → Silver → Gold trong stack riêng"""

import csv
import json
import os
import subprocess
import uuid
from decimal import Decimal
from pathlib import Path

from confluent_kafka import Producer
from confluent_kafka.admin import AdminClient, NewTopic


ROOT = Path(__file__).resolve().parents[1]


def write_csv(path, rows):
    path.parent.mkdir(parents=True, exist_ok=True)

    with path.open("w", newline="") as stream:
        writer = csv.DictWriter(stream, fieldnames=list(rows[0]))
        writer.writeheader()
        writer.writerows(rows)


def fixtures(folder):
    raw = folder / "raw/D"
    sales = []

    for index in range(500):
        product = index % 10 + 1
        sales.append(
            {
                "OrderKey": index // 2 + 1,
                "LineNumber": index % 2 + 1,
                "OrderDate": "2024-01-02",
                "DeliveryDate": "2024-01-04",
                "CustomerKey": (index // 2) % 20 + 1,
                "StoreKey": [10, 20, 999999][(index // 2) % 3],
                "ProductKey": product,
                "Quantity": index % 4 + 1,
                "UnitPrice": str(20 + product),
                "NetPrice": str(18 + product),
                "UnitCost": "8",
                "CurrencyCode": "USD",
                "ExchangeRate": "1",
            }
        )

    write_csv(raw / "sales.csv", sales)
    write_csv(
        raw / "product.csv",
        [
            {
                "ProductKey": i,
                "ProductName": f"Sản phẩm {i}",
                "CategoryName": f"Nhóm {i % 2}",
                "Brand": "Fixture",
            }
            for i in range(1, 11)
        ],
    )
    write_csv(
        raw / "customer.csv",
        [{"CustomerKey": i, "CountryFull": "Vietnam"} for i in range(1, 21)],
    )
    write_csv(
        raw / "store.csv",
        [
            {
                "StoreKey": i,
                "Description": f"Cửa hàng {i}",
                "CountryName": "Vietnam",
            }
            for i in [10, 20, 999999]
        ],
    )
    write_csv(
        raw / "currencyexchange.csv",
        [
            {
                "Date": "2024-01-02",
                "FromCurrency": "USD",
                "ToCurrency": "USD",
                "Exchange": "1",
            }
        ],
    )

    return sales


def send(sales, topic):
    admin = AdminClient({"bootstrap.servers": "localhost:29092"})
    admin.create_topics(
        [NewTopic(topic, num_partitions=1, replication_factor=1)]
    )[topic].result(timeout=30)

    producer = Producer(
        {"bootstrap.servers": "localhost:29092", "enable.idempotence": True}
    )
    errors = []

    def delivered(error, message):
        if error:
            errors.append(str(error))

    for row in [*sales, *sales[:50]]:
        producer.produce(
            topic,
            key=f"{row['OrderKey']}|{row['LineNumber']}",
            value=json.dumps(row),
            callback=delivered,
        )
        producer.poll(0)

    for payload in ["not-json", "{}", "[]"]:
        producer.produce(topic, value=payload, callback=delivered)

    assert producer.flush(60) == 0
    assert not errors, errors


def main():
    run_id = uuid.uuid4().hex[:10]
    folder = ROOT / "work/ci" / run_id
    data = folder / "data"
    artifacts = folder / "artifacts"
    artifacts.mkdir(parents=True)
    sales = fixtures(data)

    environment = {
        **os.environ,
        "CI_DATA_DIR": str(data),
        "CI_ARTIFACT_DIR": str(artifacts),
        "KAFKA_HOST_PORT": "29092",
    }
    compose = [
        "docker",
        "compose",
        "-p",
        f"contoso-ci-{run_id}",
        "-f",
        "docker-compose.yml",
        "-f",
        "compose.lite.yml",
        "-f",
        "compose.ci.yml",
    ]

    def command(args, log_name):
        with (folder / f"{log_name}.log").open("w") as log:
            subprocess.run(
                [*compose, *args],
                cwd=ROOT,
                env=environment,
                stdout=log,
                stderr=subprocess.STDOUT,
                check=True,
                timeout=1200,
            )

    def spark(name, job, *args):
        command(
            [
                "run",
                "--rm",
                "--no-deps",
                "--use-aliases",
                "spark",
                "--master",
                "local[2]",
                "--driver-memory",
                "1g",
                "--conf",
                "spark.driver.host=spark",
                "--conf",
                "spark.driver.bindAddress=0.0.0.0",
                "--conf",
                "spark.sql.shuffle.partitions=2",
                "--conf",
                "spark.databricks.delta.snapshotPartitions=2",
                f"/app/jobs/{job}",
                "--namespace",
                "core",
                *args,
            ],
            name,
        )

    try:
        command(["up", "-d", "--wait", "redpanda"], "broker")
        topic = f"contoso.sales.ci.{run_id}"
        send(sales, topic)

        spark("stream", "pipeline.py", "--topic", topic)
        spark("silver_verify", "verify_stage2.py", "--expected", "500")
        spark("gold", "batch.py", "--step", "all")

        silver = json.loads((artifacts / "evidence/core.json").read_text())
        gold = json.loads((artifacts / "evidence/gold_core.json").read_text())
        expected = sum(
            Decimal(str(row["Quantity"])) * Decimal(row["NetPrice"])
            for row in sales
        )

        assert silver["bronze_messages"] == 553
        assert silver["quarantine"] == 3
        assert gold["rows"] == 500
        assert Decimal(gold["revenue_usd"]) == expected

        result = {
            "passed": True,
            "run_id": run_id,
            "data": str(data),
            "evidence": str(artifacts / "evidence"),
            "source_rows": 500,
            "messages": 553,
            "silver_rows": 500,
            "quarantine": 3,
            "gold_rows": 500,
            "revenue_usd": str(expected),
        }
        (ROOT / "work/ci/last_run.json").write_text(
            json.dumps(result, indent=2)
        )
        (folder / "result.json").write_text(json.dumps(result, indent=2))

        print(json.dumps(result, indent=2), flush=True)
    finally:
        try:
            # Linux giữ UID của container, trả quyền cho tiến trình chạy CI
            command(
                [
                    "run",
                    "--rm",
                    "--no-deps",
                    "--entrypoint",
                    "/bin/chown",
                    "spark",
                    "-R",
                    f"{os.getuid()}:{os.getgid()}",
                    "/data",
                    "/artifacts",
                ],
                "ownership",
            )
        finally:
            # Chỉ dọn container/volume mang tên ngẫu nhiên của lượt CI này
            command(["down", "--volumes"], "cleanup")


if __name__ == "__main__":
    main()
