#!/usr/bin/env python3
"""Tải dữ liệu từ nguồn vào /data/raw/<option>

Chạy qua Docker Compose
    docker compose run --rm fetch D
    docker compose run --rm fetch A --month 2024-07
    docker compose run --rm fetch A --list

Xem nguồn, định dạng, dung lượng và giấy phép trong DATASETS.md
File đã có sẽ được dùng lại, file tải dở giữ đuôi .part"""

import argparse
import calendar
import csv
import glob
import os
import subprocess
import sys
import urllib.parse
import urllib.error
import urllib.request
import zipfile

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from datasets import RAW_ROOT, SPECS  # noqa: E402

# Nguồn trong bộ lớp được kiểm ngày 31/10 và 23/12/2026, xem DATASETS.md
NYC_TRIPS = "https://d37ci6vzurychx.cloudfront.net/trip-data/yellow_tripdata_{y}-{m:02d}.parquet"
NYC_ZONES = "https://d37ci6vzurychx.cloudfront.net/misc/taxi_zone_lookup.csv"
CHI_API = "https://data.cityofchicago.org/resource/{id}.csv"
CHI_TAXI = "ajtu-isnz"  # Chuyến taxi từ năm 2024
CHI_AREAS = "igwz-8jzy"  # Bảng 77 khu vực
BTS_ZIP = (
    "https://transtats.bts.gov/PREZIP/"
    "On_Time_Reporting_Carrier_On_Time_Performance_1987_present_{y}_{m}.zip"
)
BTS_LOOKUP = "https://www.transtats.bts.gov/Download_Lookup.asp?Y11x72={key}"
BTS_LOOKUPS = {
    "L_AIRPORT": "Y_NVecbeg",
    "L_UNIQUE_CARRIERS": "Y_haVdhR_PNeeVRef",
    "L_CANCELLATION": "Y_PNaPRYYNgVba",
}
CONTOSO = (
    "https://github.com/sql-bi/Contoso-Data-Generator-V2-Data/releases/download/"
    "ready-to-use-data/csv-1m.7z"
)
CJ_RAW = (
    "https://github.com/bradleyboehmke/completejourney/raw/master/data/{name}"
)
# File R gồm tên file và tên đối tượng bên trong
# File .rds không cần tên đối tượng, .rda dùng tên trùng với tên file
CJ_FILES = [
    ("transactions.rds", None),
    ("demographics.rda", "demographics"),
    ("products.rda", "products"),
    ("campaigns.rda", "campaigns"),
    ("campaign_descriptions.rda", "campaign_descriptions"),
    ("coupons.rda", "coupons"),
    ("coupon_redemptions.rda", "coupon_redemptions"),
    ("promotions_sample.rda", "promotions_sample"),
]
# Địa chỉ tải REES46 từ Kaggle
# Ngày 24/12/2026, bộ lớp tải được ZIP mà không cần tài khoản
REES46_PAGE = "https://www.kaggle.com/datasets/mkechinov/ecommerce-events-history-in-cosmetics-shop"
REES46_ZIP = "https://www.kaggle.com/api/v1/datasets/download/mkechinov/ecommerce-events-history-in-cosmetics-shop"
# Các tháng trong ZIP, từ 2019-Oct.csv đến 2020-Feb.csv
REES46_MONTHS = [(2019, 10), (2019, 11), (2019, 12), (2020, 1), (2020, 2)]

# Bảng mã NYC theo tài liệu mô tả dữ liệu TLC, bản 05/11/2026
# https://www.nyc.gov/assets/tlc/downloads/pdf/data_dictionary_trip_records_yellow.pdf
# File chuyến đi chỉ có mã, các CSV nhỏ bổ sung tên để dựng dimension
NYC_CODES = {
    "vendor.csv": (
        ["vendor_id", "vendor_name"],
        [
            (1, "Creative Mobile Technologies, LLC"),
            (2, "Curb Mobility, LLC"),
            (6, "Myle Technologies Inc"),
            (7, "Helix"),
        ],
    ),
    "rate_code.csv": (
        ["ratecode_id", "rate_code"],
        [
            (1, "Standard rate"),
            (2, "JFK"),
            (3, "Newark"),
            (4, "Nassau or Westchester"),
            (5, "Negotiated fare"),
            (6, "Group ride"),
            (99, "Null/unknown"),
        ],
    ),
    "payment_type.csv": (
        ["payment_type", "payment_name"],
        [
            (0, "Flex Fare trip"),
            (1, "Credit card"),
            (2, "Cash"),
            (3, "No charge"),
            (4, "Dispute"),
            (5, "Unknown"),
            (6, "Voided trip"),
        ],
    ),
}

# Số dòng mỗi trang API Chicago, một tháng khoảng 550.000 dòng
CHI_PAGE = 100_000


def download(url, path):
    """Tải URL về file .part rồi đổi tên khi xong, bỏ qua file đã có"""

    if os.path.exists(path):
        print(f"  skip (already there) {os.path.basename(path)}")

        return os.path.getsize(path)

    print(f"  get {url}")

    tmp = path + ".part"

    req = urllib.request.Request(
        url, headers={"User-Agent": "course-final-project-fetch/1.0"}
    )

    with (
        urllib.request.urlopen(req, timeout=300) as resp,
        open(tmp, "wb") as fh,
    ):
        while True:
            chunk = resp.read(1 << 20)

            if not chunk:
                break

            fh.write(chunk)

    os.rename(tmp, path)

    return os.path.getsize(path)


def write_csv(path, header, rows):
    """Ghi bảng mã nhỏ ra CSV"""

    with open(path, "w", newline="", encoding="utf-8") as fh:
        w = csv.writer(fh)

        w.writerow(header)

        w.writerows(rows)

    print(f"  wrote {os.path.basename(path)} ({len(rows)} rows)")


def parse_month(text):
    """Tách chuỗi YYYY-MM thành năm và tháng"""

    y, m = (int(p) for p in text.split("-"))

    if not 1 <= m <= 12:
        raise ValueError(f"bad month: {text}")

    return y, m


def fetch_a(out, args):
    """Tải Parquet theo tháng, bảng zone và các bảng mã cho NYC Taxi"""

    for y, m in args.months:
        download(
            NYC_TRIPS.format(y=y, m=m),
            os.path.join(out, f"yellow_tripdata_{y}-{m:02d}.parquet"),
        )

    download(NYC_ZONES, os.path.join(out, "taxi_zone_lookup.csv"))

    for name, (header, rows) in NYC_CODES.items():
        write_csv(os.path.join(out, name), header, rows)


def fetch_b(out, args):
    """Tải Chicago Taxi theo tháng qua API Socrata, kèm bảng khu vực

    Chia trang 100.000 dòng để tải lại được khi một trang lỗi"""

    for y, m in args.months:
        start = f"{y}-{m:02d}-01T00:00:00"

        ny, nm = (y + 1, 1) if m == 12 else (y, m + 1)

        end = f"{ny}-{nm:02d}-01T00:00:00"

        where = (
            f"trip_start_timestamp >= '{start}' "
            f"AND trip_start_timestamp < '{end}'"
        )

        page = 0

        while True:
            path = os.path.join(out, f"taxi_trips_{y}-{m:02d}_p{page:02d}.csv")

            query = urllib.parse.urlencode(
                {
                    "$where": where,
                    "$order": "trip_id",
                    "$limit": CHI_PAGE,
                    "$offset": page * CHI_PAGE,
                }
            )

            download(CHI_API.format(id=CHI_TAXI) + "?" + query, path)

            with open(path, encoding="utf-8") as fh:
                rows = sum(1 for _ in fh) - 1

            print(f"  page {page}: {rows} rows")

            if rows < CHI_PAGE:
                break

            page += 1

    query = urllib.parse.urlencode(
        {"$select": "area_numbe,community", "$limit": 1000}
    )

    download(
        CHI_API.format(id=CHI_AREAS) + "?" + query,
        os.path.join(out, "community_areas.csv"),
    )


def to_utf8(path):
    """Chuyển file bảng tra từ Latin-1 sang UTF-8"""

    raw = open(path, "rb").read()

    try:
        raw.decode("utf-8")

        return
    except UnicodeDecodeError:
        pass

    with open(path, "w", encoding="utf-8") as fh:
        fh.write(raw.decode("latin-1"))

    print(f"  converted {os.path.basename(path)} from Latin-1 to UTF-8")


def fetch_c(out, args):
    """Tải file ZIP chuyến bay theo tháng và ba bảng tra của BTS"""

    for y, m in args.months:
        zpath = os.path.join(out, f"ontime_{y}_{m}.zip")

        download(BTS_ZIP.format(y=y, m=m), zpath)

        subprocess.run(["unzip", "-o", "-q", zpath, "-d", out], check=True)

        # ZIP có readme.html mô tả 110 cột
        if os.path.exists(os.path.join(out, "readme.html")):
            os.replace(
                os.path.join(out, "readme.html"),
                os.path.join(out, "bts_readme.html"),
            )

    for name, key in BTS_LOOKUPS.items():
        path = os.path.join(out, name + ".csv")

        download(BTS_LOOKUP.format(key=key), path)

        to_utf8(path)


def fetch_d(out, args):
    """Tải và giải nén Contoso V2 bản một triệu đơn, không dùng --month"""

    apath = os.path.join(out, "csv-1m.7z")

    download(CONTOSO, apath)

    if not os.path.exists(os.path.join(out, "sales.csv")):
        subprocess.run(
            ["7z", "x", "-y", f"-o{out}", apath],
            check=True,
            stdout=subprocess.DEVNULL,
        )

    # Đưa CSV trong thư mục con sau giải nén về đúng thư mục đầu ra
    for f in glob.glob(os.path.join(out, "*", "*.csv")):
        os.replace(f, os.path.join(out, os.path.basename(f)))


def r_to_parquet(rpath, obj, ppath):
    """Đọc file R .rds hoặc .rda rồi ghi Parquet

    Tên đối tượng chỉ cần cho file .rda"""

    import pyarrow as pa

    import pyarrow.parquet as pq

    import pyreadr

    result = pyreadr.read_r(rpath)

    frame = result[obj] if obj else result[None]

    table = pa.Table.from_pandas(frame, preserve_index=False)

    pq.write_table(table, ppath)

    return table.num_rows


def fetch_e(out, args):
    """Tải dunnhumby từ gói R completejourney rồi chuyển sang Parquet

    Bản này có một năm dữ liệu, không dùng --month"""

    for name, obj in CJ_FILES:
        rpath = os.path.join(out, name)

        download(CJ_RAW.format(name=name), rpath)

        ppath = os.path.join(out, os.path.splitext(name)[0] + ".parquet")

        if not os.path.exists(ppath):
            print(
                f"  {os.path.basename(ppath)}: "
                f"{r_to_parquet(rpath, obj, ppath):,} rows"
            )


def rees46_name(y, m):
    """Đổi năm, tháng thành tên file REES46, ví dụ 2019-Oct.csv"""

    return f"{y}-{calendar.month_abbr[m]}.csv"


def fetch_f(out, args):
    """Tải ZIP REES46 từ Kaggle và chỉ giải nén các tháng được chọn

    Dùng lại ZIP đã có, kiểm quyền truy cập nếu Kaggle yêu cầu đăng nhập"""

    have = {rees46_name(y, m) for y, m in REES46_MONTHS}

    want = [rees46_name(y, m) for y, m in args.months]

    bad = [w for w in want if w not in have]

    if bad:
        sys.exit(f"option F has the months 2019-10 to 2020-02 only, not {bad}")

    zpath = os.path.join(out, "cosmetics.zip")

    try:
        download(REES46_ZIP, zpath)
    except urllib.error.HTTPError as e:
        sys.exit(
            f"Kaggle refused the download (HTTP {e.code}). "
            "Download the zip by hand from "
            f"{REES46_PAGE}, save it as {zpath} and run fetch F again."
        )

    with zipfile.ZipFile(zpath) as z:
        for name in want:
            if os.path.exists(os.path.join(out, name)):
                print(f"  skip (already there) {name}")

                continue

            z.extract(name, out)

            print(f"  unpacked {name}")


FETCHERS = {
    "A": fetch_a,
    "B": fetch_b,
    "C": fetch_c,
    "D": fetch_d,
    "E": fetch_e,
    "F": fetch_f,
}


def list_folder(out):
    """In tên file và dung lượng trong thư mục dữ liệu"""

    if not os.path.isdir(out):
        print(f"{out}: nothing downloaded yet")

        return

    total = 0

    for f in sorted(os.listdir(out)):
        size = os.path.getsize(os.path.join(out, f))

        total += size

        print(f"  {f:70s} {size / 1e6:9.1f} MB")

    print(f"  {'total':70s} {total / 1e6:9.1f} MB")


def main():
    """Đọc tham số rồi gọi hàm tải của dataset được chọn"""

    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])

    ap.add_argument("option", choices=sorted(FETCHERS))
    ap.add_argument(
        "--month",
        action="append",
        default=None,
        help="YYYY-MM cho bộ A, B, C, F; lặp tham số để chọn nhiều tháng. "
        "Mặc định 2024-07, riêng F là 2019-10 đến tối đa 2020-02",
    )
    ap.add_argument(
        "--list", action="store_true", help="chỉ liệt kê dữ liệu đã tải"
    )

    args = ap.parse_args()

    default_month = "2019-10" if args.option == "F" else "2024-07"

    args.months = [parse_month(m) for m in (args.month or [default_month])]

    out = os.path.join(RAW_ROOT, args.option)

    if args.list:
        list_folder(out)

        return

    os.makedirs(out, exist_ok=True)

    print(f"option {args.option} ({SPECS[args.option]['name']}) -> {out}")

    FETCHERS[args.option](out, args)

    list_folder(out)

    print(
        f"done. Fact files for the producer: "
        f"{out}/{SPECS[args.option]['fact_glob']}"
    )


if __name__ == "__main__":
    main()
