#!/usr/bin/env python3
"""Phát dữ liệu fact vào Kafka theo thời gian sự kiện

Ví dụ
    docker compose run --rm producer A --from 2024-07-01 --to 2024-08-01
    docker compose run --rm producer D --limit 1000 --duplicates 0.01

Mỗi message chứa một dòng nguồn ở dạng JSON
Key Kafka lấy từ cấu hình dataset, topic mới mặc định có 3 partition
Parquet giữ kiểu gốc, CSV giữ dạng chuỗi và ô trống thành null
Headers source_file, source_row lưu vị trí trước khi sắp xếp, đếm từ 0

Phát lại sẽ gửi lại cùng dòng nguồn, job Silver cần chống trùng
--duplicates thêm dòng trùng, --late phát lệch thứ tự
--garbage thêm message hỏng, --dirty làm âm số hoặc xóa trường bắt buộc
Các tỷ lệ lỗi mặc định bằng 0, --seed giúp lặp lại cùng kịch bản
Cuối lượt phát, ghi số đếm vào /data/raw/<option>/_replay/ để đối soát"""

import argparse
import csv
import datetime as dt
import decimal
import glob
import heapq
import json
import math
import os
import random
import sys
import time

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.csv as pacsv
import pyarrow.parquet as pq

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from datasets import RAW_ROOT, SPECS  # noqa: E402

BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP", "redpanda:9092")


def read_csv_as_text(path):
    """Đọc CSV dưới dạng chuỗi, ô trống thành null

    Giữ số 0 đầu chuỗi và bỏ cột không có tên trong header"""

    with open(path, newline="", encoding="utf-8") as fh:
        header = next(csv.reader(fh))

    names = [h if h else f"__empty_{i}" for i, h in enumerate(header)]

    table = pacsv.read_csv(
        path,
        read_options=pacsv.ReadOptions(
            column_names=names, skip_rows=1, block_size=64 << 20
        ),
        convert_options=pacsv.ConvertOptions(
            column_types={n: pa.string() for n in names},
            strings_can_be_null=True,
        ),
    )

    return table.drop_columns([n for n in names if n.startswith("__empty_")])


def load_fact(spec, folder):
    """Đọc fact, thêm tên file và số dòng trước khi sắp xếp"""

    files = sorted(glob.glob(os.path.join(folder, spec["fact_glob"])))

    if not files:
        sys.exit(
            f"no fact files {spec['fact_glob']} in {folder}: "
            "run the fetch tool first (see DATASETS.md)"
        )

    parts = []

    for f in files:
        t = (
            pq.read_table(f)
            if spec["fact_format"] == "parquet"
            else read_csv_as_text(f)
        )

        t = t.append_column(
            "__file", pa.array([os.path.basename(f)] * t.num_rows, pa.string())
        )

        t = t.append_column("__row", pa.array(range(t.num_rows), pa.int64()))

        parts.append(t)

        print(f"  read {os.path.basename(f)}: {t.num_rows:,} rows")

    # File NYC từ 2025 có thêm cột, các tháng cũ được điền null
    return pa.concat_tables(parts, promote_options="default")


def select_rows(table, spec, start, end, limit):
    """Lọc thời gian, sắp xếp rồi lấy tối đa limit dòng

    Mốc đầu được lấy, mốc cuối bị loại, ngày dùng dạng ISO để so sánh chuỗi"""

    t = pc.cast(table[spec["time_col"]], pa.string())

    mask = None

    if start:
        mask = pc.greater_equal(t, start)

    if end:
        m2 = pc.less(t, end)

        mask = m2 if mask is None else pc.and_(mask, m2)

    if mask is not None:
        table = table.filter(mask)

    table = table.sort_by([(c, "ascending") for c in spec["sort_by"]])

    if limit:
        table = table.slice(0, limit)

    return table


def clean_value(v):
    """Đổi ngày giờ sang chuỗi ISO, NaN thành null để ghi JSON"""

    if isinstance(v, (dt.datetime, dt.date, dt.time)):
        return v.isoformat()

    if isinstance(v, float) and math.isnan(v):
        return None

    if isinstance(v, decimal.Decimal):
        return float(v)

    return v


def damage(record, spec, rng):
    """Làm âm một số hoặc xóa trường bắt buộc theo tùy chọn --dirty"""

    if rng.random() < 0.5:
        col = rng.choice(spec["numeric_cols"])

        v = record.get(col)

        try:
            num = float(v)
        except (TypeError, ValueError):
            num = 1.0

        new = -abs(num) if num != 0 else -1.0

        record[col] = str(new) if isinstance(v, str) else new

        return f"negative {col}"

    col = rng.choice(spec["required_cols"])

    record[col] = None

    return f"null {col}"


def garbage_message(spec, i, rng):
    """Tạo lần lượt ba loại message lỗi cho --garbage"""

    kind = i % 3

    if kind == 0:
        return f"<html>502 Bad Gateway #{i}</html>".encode()

    if kind == 1:
        rec = {c: None for c in spec["required_cols"][1:]}

        rec["note"] = f"required field {spec['required_cols'][0]} missing #{i}"

        return json.dumps(rec).encode()

    rec = {c: "n/a" for c in spec["numeric_cols"]}

    rec[spec["time_col"]] = "not-a-time"

    rec["seq"] = i

    return json.dumps(rec).encode()


def ensure_topic(admin, topic, partitions):
    """Tạo topic với số partition chỉ định nếu chưa tồn tại"""

    from confluent_kafka.admin import NewTopic

    if topic in admin.list_topics(timeout=15).topics:
        return

    admin.create_topics(
        [NewTopic(topic, num_partitions=partitions, replication_factor=1)]
    )[topic].result()

    print(f"created topic {topic} ({partitions} partitions)")


class Sender:
    """Gửi message theo tốc độ --rate, hoặc chỉ in mẫu với --dry-run"""

    def __init__(self, args, topic):
        """Khởi tạo producer theo topic, tốc độ và chế độ chạy"""

        # Topic nhận dữ liệu
        self.topic = topic

        # Số message mỗi giây, 0 là gửi hết tốc độ
        self.rate = args.rate

        # Chỉ in mẫu khi chạy thử
        self.dry_run = args.dry_run

        # Tổng message đã đưa vào hàm gửi
        self.count = 0

        # Số message gửi lỗi
        self.errors = 0

        self._t0 = time.monotonic()

        self._producer = None

        if not self.dry_run:
            from confluent_kafka import Producer
            from confluent_kafka.admin import AdminClient

            ensure_topic(
                AdminClient({"bootstrap.servers": BOOTSTRAP}),
                topic,
                args.partitions,
            )

            # Bật chống trùng khi gửi lại do lỗi mạng
            # Dòng trùng thử nghiệm vẫn được gửi theo --duplicates
            self._producer = Producer(
                {
                    "bootstrap.servers": BOOTSTRAP,
                    "enable.idempotence": True,
                    "linger.ms": 50,
                    "compression.type": "lz4",
                    "queue.buffering.max.messages": 500_000,
                }
            )

    def _report(self, err, _msg):
        """Nhận kết quả gửi từ Kafka và đếm lỗi"""

        if err is not None:
            self.errors += 1

            if self.errors <= 5:
                print(f"  delivery failed: {err}")

    def send(self, key, value, headers):
        """Gửi một message, chờ nếu vượt tốc độ đã đặt"""

        self.count += 1

        if self.dry_run:
            if self.count <= 20:
                print(
                    f"  key={key.decode() if key else None} "
                    f"headers={dict(headers)} "
                    f"value={value.decode()[:300]}"
                )

            return

        if self.rate and self.count % 50 == 0:
            ahead = self.count / self.rate - (time.monotonic() - self._t0)

            if ahead > 0:
                time.sleep(ahead)

        while True:
            try:
                self._producer.produce(
                    self.topic,
                    key=key,
                    value=value,
                    headers=headers,
                    on_delivery=self._report,
                )

                break
            except BufferError:
                self._producer.poll(0.5)

        self._producer.poll(0)

    def close(self):
        """Đợi các message gửi xong, tối đa 120 giây"""

        if self._producer is not None:
            left = self._producer.flush(120)

            if left:
                print(f"  WARNING: {left} messages not delivered after 120 s")

                self.errors += left


def replay(args):
    """Đọc và phát fact, kèm các lỗi đã chọn

    Hàng đợi giữ message trễ hoặc trùng đến đúng lượt gửi"""

    spec = SPECS[args.option]

    folder = os.path.join(RAW_ROOT, args.option)

    topic = args.topic or spec["topic"]

    print(
        f"option {args.option} ({spec['name']}) "
        f"-> topic {topic} at {BOOTSTRAP}"
    )

    table = load_fact(spec, folder)

    rows_read = table.num_rows

    table = select_rows(table, spec, args.start, args.end, args.limit)

    print(
        f"  {table.num_rows:,} of {rows_read:,} rows selected"
        f" (window {args.start or '-'} .. {args.end or '-'}, "
        f"limit {args.limit or '-'})"
    )

    if table.num_rows == 0:
        sys.exit(
            "nothing to send: check --from/--to against the dates of the files"
        )

    rng = random.Random(args.seed)

    sender = Sender(args, topic)

    counts = {
        "rows_sent": 0,
        "duplicates": 0,
        "late": 0,
        "garbage": 0,
        "dirty": 0,
    }

    waiting = []  # Hàng đợi theo lượt gửi, thứ tự phụ, key, value và headers

    seq = 0

    data_cols = [c for c in table.column_names if not c.startswith("__")]

    first_time = last_time = None

    def release(upto):
        """Gửi các message trong hàng đợi đã đến lượt"""

        while waiting and waiting[0][0] <= upto:
            _, _, k, v, h = heapq.heappop(waiting)

            sender.send(k, v, h)

    for batch in table.to_batches(max_chunksize=10_000):
        for row in batch.to_pylist():
            rec = {c: clean_value(row[c]) for c in data_cols}

            if first_time is None:
                first_time = rec[spec["time_col"]]

            last_time = rec[spec["time_col"]]

            if args.dirty and rng.random() < args.dirty:
                damage(rec, spec, rng)

                counts["dirty"] += 1

            key_parts = [rec.get(c) for c in spec["key_cols"]]

            key = (
                None
                if any(p is None for p in key_parts)
                else "|".join(str(p) for p in key_parts).encode()
            )

            value = json.dumps(rec, ensure_ascii=False).encode()

            headers = [
                ("source_file", row["__file"].encode()),
                ("source_row", str(row["__row"]).encode()),
            ]

            n = counts["rows_sent"]

            release(n)

            if args.late and rng.random() < args.late:
                heapq.heappush(
                    waiting,
                    (
                        n + rng.randint(1, args.late_by),
                        seq,
                        key,
                        value,
                        headers,
                    ),
                )

                counts["late"] += 1
            else:
                sender.send(key, value, headers)

            seq += 1

            if args.duplicates and rng.random() < args.duplicates:
                heapq.heappush(
                    waiting,
                    (
                        n + rng.randint(1, args.late_by),
                        seq,
                        key,
                        value,
                        headers,
                    ),
                )

                counts["duplicates"] += 1

                seq += 1

            if args.garbage and rng.random() < args.garbage:
                sender.send(
                    None,
                    garbage_message(spec, counts["garbage"], rng),
                    [("source_file", b"garbage")],
                )

                counts["garbage"] += 1

            counts["rows_sent"] += 1

            if counts["rows_sent"] % 100_000 == 0:
                print(
                    f"  {counts['rows_sent']:,} rows sent, "
                    f"event time {last_time}"
                )

    release(math.inf)

    sender.close()

    counts.update(
        {
            "messages_total": sender.count,
            "delivery_errors": sender.errors,
            "first_event_time": first_time,
            "last_event_time": last_time,
        }
    )

    return counts


def write_control(args, counts):
    """Ghi số đếm của lượt phát vào /data/raw/<option>/_replay/"""

    out = os.path.join(RAW_ROOT, args.option, "_replay")

    os.makedirs(out, exist_ok=True)

    stamp = dt.datetime.now(dt.timezone.utc).strftime("%Y%m%dT%H%M%SZ")

    topic = args.topic or SPECS[args.option]["topic"]

    path = os.path.join(out, f"{topic}_{stamp}.json")

    doc = {
        "option": args.option,
        "topic": topic,
        "sent_at_utc": stamp,
        "args": {k: v for k, v in vars(args).items() if k not in ("option",)},
        **counts,
    }

    with open(path, "w") as fh:
        json.dump(doc, fh, indent=2, default=str)

    return path


def main():
    """Đọc tham số, phát dữ liệu rồi lưu số đếm"""

    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])

    ap.add_argument("option", choices=sorted(SPECS))
    ap.add_argument(
        "--from",
        dest="start",
        help="mốc bắt đầu, có lấy mốc này, ví dụ 2024-07-01",
    )
    ap.add_argument(
        "--to", dest="end", help="mốc kết thúc, bỏ mốc này, ví dụ 2024-07-02"
    )
    ap.add_argument(
        "--limit", type=int, help="số dòng tối đa sau khi lọc thời gian"
    )
    ap.add_argument(
        "--rate",
        type=float,
        default=2000,
        help="số bản tin mỗi giây, 0 là gửi hết tốc độ",
    )
    ap.add_argument("--topic", help="topic đích, mặc định theo bộ dữ liệu")
    ap.add_argument(
        "--partitions", type=int, default=3, help="số phân vùng khi tạo topic"
    )
    ap.add_argument(
        "--duplicates",
        type=float,
        default=0.0,
        help="tỷ lệ dòng phát thêm một lần",
    )
    ap.add_argument(
        "--late", type=float, default=0.0, help="tỷ lệ dòng phát trễ thứ tự"
    )
    ap.add_argument(
        "--late-by",
        type=int,
        default=5000,
        help="trễ tối đa N lượt phát cho dòng trễ hoặc trùng",
    )
    ap.add_argument(
        "--garbage",
        type=float,
        default=0.0,
        help="tỷ lệ bản tin hỏng thêm vào",
    )
    ap.add_argument(
        "--dirty",
        type=float,
        default=0.0,
        help="tỷ lệ dòng có trường bị làm sai",
    )
    ap.add_argument(
        "--seed",
        type=int,
        default=42,
        help="giá trị khởi tạo để lặp lại cùng bộ lỗi",
    )
    ap.add_argument(
        "--dry-run",
        action="store_true",
        help="chỉ in 20 bản tin đầu, không gửi Kafka",
    )

    args = ap.parse_args()

    for name in ("duplicates", "late", "garbage", "dirty"):
        if not 0 <= getattr(args, name) <= 1:
            ap.error(f"--{name} is a fraction between 0 and 1")

    t0 = time.monotonic()

    counts = replay(args)

    secs = time.monotonic() - t0

    print(
        f"done in {secs:,.0f} s: "
        + ", ".join(f"{k} {v}" for k, v in counts.items())
    )

    if not args.dry_run:
        print(f"control file: {write_control(args, counts)}")

    if counts["delivery_errors"]:
        sys.exit(1)


if __name__ == "__main__":
    main()
