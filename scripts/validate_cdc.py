"""Kiểm CDC thật, chạy luân phiên nguồn và Spark để tiết kiệm RAM"""

import json
import subprocess
import time
import urllib.error
import urllib.request
from collections import Counter
from pathlib import Path


ROOT = Path(__file__).resolve().parents[1]
COMPOSE = [
    "docker",
    "compose",
    "-f",
    "docker-compose.yml",
    "-f",
    "compose.cdc.yml",
]
TOPIC = "contoso_ops.public.store_delivery_policy"
LOGS = ROOT / "artifacts/logs"
EVIDENCE = ROOT / "artifacts/evidence"


def command(args, *, sql=None, check=True, timeout=300):
    result = subprocess.run(
        [*COMPOSE, *args],
        cwd=ROOT,
        input=sql,
        text=True,
        capture_output=True,
        timeout=timeout,
        check=False,
    )

    if check and result.returncode:
        raise RuntimeError(result.stdout[-1000:] + result.stderr[-2000:])

    return result.stdout


def database(sql):
    return command(
        [
            "exec",
            "-T",
            "ops-postgres",
            "psql",
            "-U",
            "contoso_admin",
            "-d",
            "contoso_ops",
            "-v",
            "ON_ERROR_STOP=1",
            "-At",
        ],
        sql=sql,
    )


def request(path, body=None):
    data = json.dumps(body).encode() if body is not None else None
    req = urllib.request.Request(
        "http://127.0.0.1:8083/" + path,
        data=data,
        headers={"Content-Type": "application/json"},
        method="PUT" if body is not None else "GET",
    )

    with urllib.request.urlopen(req, timeout=10) as response:
        return json.load(response)


def source_rows():
    value = database("""
        SELECT json_agg(t) FROM (
            SELECT store_id, sla_days FROM public.store_delivery_policy
            ORDER BY store_id
        ) t;
    """)

    return json.loads(value)


def kafka_events():
    output = command(
        [
            "exec",
            "-T",
            "-e",
            "KAFKA_HEAP_OPTS=-Xms32m -Xmx128m",
            "kafka-cdc",
            "/opt/kafka/bin/kafka-console-consumer.sh",
            "--bootstrap-server",
            "kafka-cdc:9092",
            "--topic",
            TOPIC,
            "--from-beginning",
            "--timeout-ms",
            "2000",
        ],
        check=False,
        timeout=40,
    )
    events = []

    for line in output.splitlines():
        try:
            value = json.loads(line)
        except ValueError:
            continue

        if isinstance(value, dict) and "op" in value:
            events.append(value)

    return events


def wait_events(expected, require_changes=False):
    deadline = time.monotonic() + 300

    while time.monotonic() < deadline:
        events = kafka_events()
        current = {}

        for event in events:
            row = event["after"] or event["before"]

            if event["op"] == "d":
                current.pop(row["store_id"], None)
            else:
                current[row["store_id"]] = row["sla_days"]

        actual = [
            {"store_id": key, "sla_days": value}
            for key, value in sorted(current.items())
        ]
        operations = Counter(event["op"] for event in events)
        changes_ready = all(operations[op] > 0 for op in "rcud")

        if actual == expected and (not require_changes or changes_ready):
            return dict(operations)

        time.sleep(3)

    raise TimeoutError("Kafka chưa nhận đủ trạng thái nguồn")


def start_source():
    command(["up", "-d", "--wait", "kafka-cdc", "ops-postgres"])


def start_connector():
    command(["up", "-d", "connect"])
    config = json.loads(
        (ROOT / "infra/cdc/connector.example.json").read_text()
    )
    deadline = time.monotonic() + 240

    while time.monotonic() < deadline:
        try:
            request("connectors/contoso-policy/config", config)
            status = request("connectors/contoso-policy/status")
        except (urllib.error.URLError, TimeoutError, ConnectionError):
            time.sleep(3)
            continue

        if status["connector"]["state"] == "RUNNING" and status["tasks"]:
            if all(task["state"] == "RUNNING" for task in status["tasks"]):
                (EVIDENCE / "debezium_status.json").write_text(
                    json.dumps(status, indent=2)
                )
                return

        time.sleep(3)

    raise TimeoutError("Debezium chưa sẵn sàng")


def spark(name, *args):
    command(["stop", "connect", "ops-postgres"])

    submit = [
        *COMPOSE,
        "run",
        "--rm",
        "--no-deps",
        "--use-aliases",
        "cdc-spark",
        "--master",
        "local[2]",
        "--driver-memory",
        "1g",
        "--conf",
        "spark.driver.host=cdc-spark",
        "--conf",
        "spark.driver.bindAddress=0.0.0.0",
        "--conf",
        "spark.sql.shuffle.partitions=2",
        "--conf",
        "spark.databricks.delta.snapshotPartitions=2",
        "/app/jobs/stream_store_policy_cdc.py",
        *args,
    ]

    with (LOGS / f"{name}.log").open("w") as log:
        subprocess.run(
            submit,
            cwd=ROOT,
            stdout=log,
            stderr=subprocess.STDOUT,
            check=True,
            timeout=900,
        )


def active(rows):
    return sorted(
        [
            {"store_id": row["store_id"], "sla_days": row["sla_days"]}
            for row in rows
            if not row["is_deleted"]
        ],
        key=lambda row: row["store_id"],
    )


def main():
    LOGS.mkdir(parents=True, exist_ok=True)
    EVIDENCE.mkdir(parents=True, exist_ok=True)

    # Chỉ dừng service của project hiện tại
    command(
        [
            "stop",
            "redpanda",
            "airflow-scheduler",
            "airflow-dag-processor",
            "airflow-apiserver",
            "spark-worker",
            "spark-master",
            "connect",
        ]
    )

    start_source()
    database((ROOT / "infra/cdc/schema.sql").read_text())
    command(
        [
            "exec",
            "-T",
            "-e",
            "KAFKA_HEAP_OPTS=-Xms32m -Xmx128m",
            "kafka-cdc",
            "/opt/kafka/bin/kafka-topics.sh",
            "--bootstrap-server",
            "kafka-cdc:9092",
            "--create",
            "--if-not-exists",
            "--topic",
            TOPIC,
            "--partitions",
            "1",
            "--replication-factor",
            "1",
        ]
    )
    before_source = source_rows()
    start_connector()
    wait_events(before_source)

    spark("cdc_before")
    before = json.loads((EVIDENCE / "cdc.json").read_text())
    assert active(before["current"]) == before_source

    (EVIDENCE / "cdc_before.json").write_text(json.dumps(before, indent=2))
    snapshot = before["snapshots"][-1]["snapshot_id"]

    start_source()
    start_connector()
    database((ROOT / "infra/cdc/scenario.sql").read_text())
    after_source = source_rows()
    wait_events(after_source, require_changes=True)

    spark("cdc_after", "--before-snapshot", str(snapshot))
    after = json.loads((EVIDENCE / "cdc.json").read_text())
    assert active(after["current"]) == after_source
    assert "sla_note" in after["columns"]
    assert all(after["operations"].get(op, 0) > 0 for op in "rcud")

    spark(
        "cdc_reapply", "--step", "reapply", "--before-snapshot", str(snapshot)
    )
    replayed = json.loads((EVIDENCE / "cdc.json").read_text())
    assert replayed["current"] == after["current"]

    result = {
        "passed": True,
        "source_before": before_source,
        "source_after": after_source,
        "iceberg_matches_source": True,
        "reapply_unchanged": True,
        "before_snapshot": snapshot,
        "operations": after["operations"],
        "schema_before": before["columns"],
        "schema_after": after["columns"],
        "time_travel": after["time_travel"],
    }
    (EVIDENCE / "cdc_validation.json").write_text(json.dumps(result, indent=2))

    print("CDC, ICEBERG, TIME TRAVEL VÀ NẠP LẠI: ĐẠT", flush=True)


if __name__ == "__main__":
    main()
