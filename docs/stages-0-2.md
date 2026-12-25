# Thực hành Giai đoạn 0–2

Các lệnh dưới đây chạy từ thư mục project · Dùng Terminal mới khi cần producer và streaming chạy cùng lúc

## Giai đoạn 0 · Môi trường

### 0.1 · Cài thư viện trên Mac

```bash
cd "$HOME/Documents/Coder/contoso-retail-lakehouse"
uv sync --locked
docker compose config --quiet
docker compose -f docker-compose.yml -f compose.lite.yml config --quiet
```

- Đầu vào gồm Docker Desktop ARM64, uv, Python 3.11 và bộ stack đã nằm trong project
- Đầu ra là `.venv` và môi trường khớp `uv.lock`
- Python trên Mac chạy khảo sát dữ liệu và producer · Spark dùng Python 3.10, Java 17 trong container
- File `.env` đặt Compose project riêng để các volume của Contoso có tên riêng

### 0.2 · Dựng image và mở Kafka

```bash
COMPOSE_PARALLEL_LIMIT=1 docker compose build spark-master airflow-scheduler
docker compose up -d redpanda
docker compose ps
mkdir -p artifacts/logs artifacts/evidence
bash scripts/spark.sh /app/jobs/stack_check.py > artifacts/logs/stack_check.log 2>&1
tail -n 15 artifacts/logs/stack_check.log
```

- Build lần đầu cần Internet · Lần sau dùng image đã có
- `scripts/spark.sh` gọi `spark-submit --master local[2] --driver-memory 1g` trong image Spark của lớp
- Hai CPU thread nằm trong một JVM · Chỉ chạy một ứng dụng Spark tại một thời điểm
- `stack_check` kiểm Kafka write/read, Structured Streaming, Delta MERGE/time travel và Iceberg MERGE/snapshot
- Đầu ra mong đợi là `STACK OK` · Lưu nhật ký để đối chiếu phiên bản và số dòng
- Giai đoạn này dùng Docker lite với Redpanda và Spark · Airflow scheduler và Spark standalone cluster triển khai ở phần điều phối sau

### 0.3 · Theo dõi máy

```bash
docker stats --no-stream
docker ps --format '{{.Names}} {{.Status}}'
```

- Docker hiện có khoảng 3,8 GiB · Khi tác vụ xong container Spark tự thoát và nhả RAM
- Nếu tác vụ exit 137, kiểm RAM trước khi phát lại · Giữ nguyên checkpoint để resume
- Dừng Redpanda bằng `docker compose stop redpanda` khi nghỉ · Khởi động lại bằng `docker compose up -d redpanda`

## Giai đoạn 1 · Nguồn và khảo sát dữ liệu

### 1.1 · Tải bộ Contoso

```bash
mkdir -p data/raw/D
curl --fail --location --retry 2 \
  'https://github.com/sql-bi/Contoso-Data-Generator-V2-Data/releases/download/ready-to-use-data/csv-1m.7z' \
  --output data/raw/D/csv-1m.7z.part
mv data/raw/D/csv-1m.7z.part data/raw/D/csv-1m.7z
bsdtar -xf data/raw/D/csv-1m.7z -C data/raw/D
head -n 3 data/raw/D/sales.csv
```

- Chỉ tải và giải nén khi chưa có các file CSV · Nếu `bsdtar` báo locale nhưng vẫn liệt kê đủ file, kiểm `sales.csv` và tiếp tục
- Nguồn là Contoso V2 của SQLBI, license MIT · File gốc giữ tại `data/raw/D`
- Fact gồm 13 cột · Khóa `OrderKey + LineNumber`, event time `OrderDate`
- Các cột tiền gồm `UnitPrice`, `NetPrice`, `UnitCost`, mã tiền `CurrencyCode` và `ExchangeRate`
- `net_local` giữ tên cũ để đối soát phát lại · Đã xác nhận ở Giai đoạn 3 rằng `NetPrice` của nguồn là giá cơ sở USD, tổng này không trộn tiền tệ

### 1.2 · Cắt tháng và đo chất lượng nguồn

```bash
uv run python scripts/prepare_data.py --month 2024-01
cat artifacts/profile/2024-01.json
```

- Script đọc từng dòng CSV và ghi ra file tháng, RAM không tăng theo số dòng nguồn
- Sau đó DuckDB dùng tối đa 2 thread và 512 MB để đo số dòng, distinct key, số lượng, ngày và lỗi
- `data/replay/2024-01/sales.csv` là file 41.583 dòng của tháng
- `source/D/sales.csv` trỏ về file tháng để dùng lại producer của lớp
- `artifacts/profile/2024-01.json` ghi tổng số dòng và SHA-256 nguồn
- `daily_counts.csv` và `currency_counts.csv` dùng vẽ phân bố ngày và loại tiền
- Mỗi dòng là một mặt hàng trong đơn · File tháng có 41.583 khóa phân biệt, 129.904 đơn vị sản phẩm

Đo lại bằng Spark và đọc notebook

```bash
bash scripts/spark.sh /app/jobs/profile_source.py > artifacts/logs/profile_spark.log 2>&1
cat artifacts/profile/spark.json
```

- Sổ tay notebook tương ứng ở `notebooks/01_source_exploration.ipynb`, dùng trong Jupyter image của lớp khi cần trình bày bài khám phá
- Trên máy cá nhân, tác vụ `profile_source.py` thực thi cùng các truy vấn rồi nhả Spark session

### 1.3 · Đọc code

- `csv.DictReader` đọc nguồn theo tên cột, một dòng mỗi vòng lặp
- `duckdb.read_csv(...).create_view(...)` cho phép truy vấn trực tiếp file nhỏ sau khi cắt
- `COUNT(DISTINCT (OrderKey, LineNumber))` kiểm khóa kép
- `SHA-256` giúp biết có đang dùng đúng bản nguồn lúc kiểm thử hay không
- Các bảng dimension CSV dùng cho Giai đoạn 3 · Đã xác nhận tỷ giá là USD → tiền địa phương, xem `docs/stages-3-5.md`

## Giai đoạn 2 · Kafka → Bronze → Silver

### 2.1 · Phát thử 5.000 dòng

```bash
uv run python scripts/replay.py D --limit 5000 --rate 1000
bash scripts/spark.sh /app/jobs/pipeline.py --namespace demo \
  > artifacts/logs/demo.log 2>&1
bash scripts/spark.sh /app/jobs/verify_stage2.py --namespace demo --expected 5000
```

- `scripts/replay.py` dùng producer gốc của trung tâm, đổi địa chỉ broker về `localhost:19092` cho tiến trình trên Mac
- Key Kafka là `OrderKey` · Dữ liệu gửi theo `OrderDate`, `OrderKey`, `LineNumber` · Có 3 phân vùng
- Đầu ra producer là tổng bản tin, số lỗi cài và delivery error · File control ở `data/replay/2024-01/source/D/_replay/`
- File control được ghi cuối mỗi lần phát · `delivery_errors` cần bằng 0

### 2.2 · Đọc luồng Spark

- `readStream.format("kafka")` nhận bản tin từ Redpanda
- Bronze ghi nội dung gốc nguyên bản và thông tin mô tả Kafka bằng Delta streaming sink
- `checkpointLocation` lưu vị trí đọc và trạng thái commit · Khi khởi động lại, Spark đọc tiếp từ checkpoint
- `availableNow=True` xử lý hết bản tin đang có rồi kết thúc truy vấn Bronze, sau đó chạy truy vấn Silver
- Silver dùng `from_json` với lược đồ text của CSV rồi `try_cast` để giá trị sai kiểu thành null
- Luật từ YAML trả `true/false/null` · `coalesce(..., false)` coi null là fail
- Mỗi bản tin giữ danh sách luật vi phạm · Một bản tin có thể vi phạm nhiều luật
- `Window.partitionBy(order_key, line_number)` chọn một dòng hợp lệ mỗi khóa trong microbatch
- `DeltaTable.merge` chỉ thêm khóa mới vào Silver · Phát lại cùng nguồn không tăng số dòng fact

### 2.3 · Các bảng đầu ra

| Bảng | Khóa | Nội dung |
|---|---|---|
| `bronze/sales_events` | Topic, phân vùng, vị trí đọc | JSON gốc, khóa Kafka, thông tin nguồn, timestamp và thời gian tiếp nhận |
| `silver/event_audit` | Topic, phân vùng, vị trí đọc | Các cột đã ép kiểu và danh sách luật vi phạm |
| `silver/quarantine` | Topic, phân vùng, vị trí đọc | Bản tin bị loại khỏi fact và lý do |
| `silver/sales_lines` | OrderKey, LineNumber | Fact sạch, một dòng mỗi khóa nghiệp vụ |

- Bảng nằm trong `data/lakehouse/<namespace>/` · Checkpoint dưới `data/checkpoints/<namespace>/bronze` và `silver`
- Bronze tăng khi phát lại vì bản tin mới có vị trí đọc mới · Bài kiểm tra chống trùng áp dụng cho khóa và chỉ số của Silver
- Audit/quarantine/Silver chống ghi trùng riêng theo khóa để thử lại được nếu tiến trình lỗi giữa các lần ghi

### 2.4 · Chạy nghiệm thu toàn tháng, phát lại và DQ

```bash
uv run python scripts/validate_stages.py
cat artifacts/evidence/core.json
cat artifacts/evidence/replay_comparison.json
cat artifacts/evidence/dq.json
```

- Script chạy tuần tự, dừng ngay nếu một bước lỗi
- Lượt core phát cả tháng qua topic `contoso.sales.core`, không gian dữ liệu `core`
- Verify kiểm 41.583 dòng Silver, 0 khóa trùng, 0 vi phạm, đối chiếu khóa nguồn và đích theo hai chiều
- Lượt phát lại phát thêm 5.000 dòng cùng nguồn, giữ checkpoint và đối chiếu số dòng, số lượng và tổng tiền gốc trước/sau
- Lượt DQ dùng topic `contoso.sales.dq`, không gian dữ liệu `dq`, seed 42 và các cờ dirty/garbage/duplicates/late
- Đối chiếu số lỗi theo luật và số dòng quarantine phân biệt với control của producer · Một dòng có thể vừa bị làm bẩn vừa được phát trùng
- Chạy lại script sẽ phát thêm bản tin thô nhưng Silver sạch vẫn giữ nguyên khóa nghiệp vụ

### 2.5 · Chạy live và khởi động lại

Terminal 1

```bash
bash scripts/spark.sh /app/jobs/pipeline.py --namespace live \
  --topic contoso.sales.live --mode live
```

Terminal 2

```bash
uv run python scripts/replay.py D --topic contoso.sales.live --limit 5000 --rate 100
```

- Tạo topic bằng một lượt producer ngắn trước khi chạy truy vấn live lần đầu nếu topic chưa tồn tại
- Trong mode live, Bronze khởi động trước, Silver khởi động ngay khi lược đồ Bronze đã có · Hai truy vấn dùng hai checkpoint trong cùng một ứng dụng Spark
- Dừng container Spark của không gian dữ liệu live bằng `docker stop <tên-container-Spark>`, giữ broker và checkpoint
- Khởi động lại đúng lệnh Terminal 1, chờ xử lý hết rồi dừng truy vấn · Chạy kiểm tra cùng không gian dữ liệu với số dòng mong đợi là 5.000
- Bài kiểm tra này dùng cùng không gian dữ liệu qua các lần khởi động lại, không xóa checkpoint để bắt đầu lại

Có thể chạy cả bài khởi động lại bằng script, khi không có Ứng dụng Spark khác đang chạy

```bash
uv run python scripts/check_live.py
cat artifacts/evidence/live.json
```

## Kiểm tra code

```bash
uv run ruff check scripts jobs/pipeline.py jobs/verify_stage2.py
uv run python -m compileall -q scripts jobs/pipeline.py jobs/verify_stage2.py
```

- `artifacts/logs/` giữ nhật ký các lượt chạy
- `artifacts/evidence/` giữ kết quả JSON kiểm tra và so sánh phát lại
- Gold, dimension batch, Airflow DAG của đồ án, Debezium và bảng điều khiển nằm ở các giai đoạn tiếp theo trong README
