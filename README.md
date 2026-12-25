# Contoso Retail Lakehouse

**Final Project Option D · Data Engineering, phân tích kinh doanh và dự báo doanh số**

[![Kiểm tra mã](https://github.com/TruongVanHien194276/contoso-retail-lakehouse/actions/workflows/ci.yml/badge.svg)](https://github.com/TruongVanHien194276/contoso-retail-lakehouse/actions/workflows/ci.yml)

- Mình xây pipeline bán lẻ từ Kafka đến Lakehouse, dùng dữ liệu Contoso để phân tích doanh thu, lãi gộp và thời gian giao hàng
- Mình bổ sung một luồng CDC từ PostgreSQL qua Debezium và Apache Kafka để theo dõi thay đổi chính sách giao hàng, lưu trạng thái trên Iceberg
- Bảng điều khiển chạy trên trình duyệt bằng Streamlit và Plotly
- Phần AI dự báo **số lượng bán theo ngày của từng nhóm sản phẩm trong 7 ngày tới**, hỗ trợ ưu tiên nhóm hàng cần theo dõi khi lên kế hoạch
- Đã triển khai các giai đoạn 0–7, có kiểm thử CDC, dự báo CPU và bộ bảo vệ
- Dashboard gồm 11 trang, phần dự báo so sánh ba model Chronos với baseline trên cùng dữ liệu
- Code dùng comment tiếng Việt, thụt lề 4 dấu cách, giới hạn 79 ký tự và cách dòng giữa các nhóm xử lý

## Bắt đầu

```bash
# Máy mới, cần Git, Docker Desktop ARM64 và uv
mkdir -p ~/Documents/Coder
cd ~/Documents/Coder
git clone https://github.com/TruongVanHien194276/contoso-retail-lakehouse.git
cd contoso-retail-lakehouse
cp .env.example .env
uv sync --locked --python 3.11
```

- Chỉ clone một lần, máy đã có project dùng lệnh mở app bên dưới
- Docker dành khoảng 4 GB RAM, chạy lần lượt từng phần theo hướng dẫn
- Lần đầu cần thời gian build image và tải nguồn, không tính vào demo 6 phút
- Clone mới làm tiếp Giai đoạn 0–2 rồi Giai đoạn 3 để có snapshot cho app
- Kiểm nhanh từ fixture không tải Contoso: build image Spark rồi chạy `scripts/ci_integration.py` và `scripts/ci_deploy.py`

```bash
cd ~/Documents/Coder/contoso-retail-lakehouse
uv sync --locked
uv run streamlit run dashboard/app.py --server.address 127.0.0.1
```

- Lệnh mở app dành cho máy đã có snapshot, clone mới cần chạy các bước nạp dữ liệu trước
- Hướng dẫn chạy đầy đủ nằm trong README này, demo tại [docs/defense-demo.md](docs/defense-demo.md)
- [Slide bảo vệ](presentation/Contoso-Retail-Lakehouse-Defense.pptx) và [bản PDF](presentation/Contoso-Retail-Lakehouse-Defense.pdf)
- [Nguồn dữ liệu](DATASETS.md) · [Đối chiếu yêu cầu trung tâm](reports/requirements.md) · [Bằng chứng nghiệm thu](reports/verification.json)


- Trên Mac 8 GB, dùng Redpanda và `compose.lite.yml` để chạy một ứng dụng Spark `local[2]` mỗi lượt
- Hai truy vấn Kafka → Bronze và Bronze → Silver nằm trong `jobs/pipeline.py`, có chế độ xử lý hết rồi thoát hoặc chạy live
- Mở kết quả tại `artifacts/profile/2024-01.json`, `artifacts/evidence/core.json`, `replay_comparison.json` và `dq.json` sau khi hoàn thành validation
- Giai đoạn 3–5 dùng `jobs/batch.py`, hai DAG trong `dags/` và app trong `dashboard/`

## 1. Phạm vi và công nghệ

| Phần | Chọn dùng | Việc cần chứng minh |
|---|---|---|
| Kafka | Redpanda cho stack lớp, Apache Kafka 4.1.1 KRaft cho luồng CDC | Topic, phân vùng, key, vị trí đọc, phát lại và consumer |
| CDC | PostgreSQL 16, Debezium 3.4.3, Kafka Connect, `pgoutput` | Chụp dữ liệu ban đầu, nhận thêm/sửa/xóa từ PostgreSQL |
| Ứng dụng Spark | PySpark 3.5.3, Spark SQL, `spark-submit` | Ứng dụng có điểm chạy, tham số, driver/executor, giao diện và mã ứng dụng |
| Spark Streaming | Structured Streaming với Kafka source, Delta source, checkpoint | Resume, giới hạn microbatch và chống ghi trùng |
| Lakehouse và Medallion | **Delta Lake 3.2.1 Bronze → Silver → Gold** cho fact bán hàng | `MERGE`, time travel, bảng dimension và Gold KPI |
| Định dạng bảng mở | **Delta Lake và Apache Iceberg 1.7.2** | Nhật ký giao dịch Delta; Iceberg catalog, thay đổi lược đồ, `MERGE` và snapshots |
| Điều phối | Airflow 3.3.2, PostgreSQL thông tin mô tả, `SparkSubmitOperator` | Hai DAG, dependency, thử lại, chạy lại không đổi kết quả |
| Chất lượng, CI/CD và vận hành | YAML, PySpark SQL, pytest, GitHub Actions, phát hành theo tag | Kiểm tra yêu cầu gộp mã, integration kiểm thử nhỏ, đóng gói theo mã commit Git, triển khai môi trường thử nghiệm và quay lại bản trước bản ứng dụng |
| BI | Parquet, DuckDB, Streamlit, Plotly | Bảng điều khiển lọc được theo ngày, sản phẩm và kênh |
| Dự báo | PyTorch CPU, Amazon Chronos-3, Pandas | Backtest theo thời gian, so sánh sai số, thời gian và RAM |
| Môi trường | Docker Compose cho pipeline, Python 3.11 và uv cho BI/ML | Cô lập dependency, khóa version, chạy lại trên máy khác |

Phiên bản Spark, Delta và Airflow giữ theo bộ `final-project-stack` của lớp · [Tương thích Spark và Delta](https://docs.delta.io/releases/)

| Phạm vi | Dữ liệu | Dùng để làm gì |
|---|---|---|
| Kiểm thử nhỏ | Tối đa 500 dòng tháng 01/2024 | Kiểm Kafka, Spark, lược đồ và checkpoint |
| Trình diễn | Tối đa 5.000 dòng tháng 01/2024 | Kiểm thử khởi động lại/phát lại, DQ, hai DAG |
| Phần chính | Toàn tháng 01/2024, tài liệu lớp ghi 41.583 dòng | Đối soát đủ nguồn, Gold KPI chính thức |
| CDC | 2–3 cửa hàng, vài thay đổi chính sách giao | Quan sát snapshot, insert, update, delete và Iceberg time travel |
| Dự báo | 01–06/2024, chạy từng tháng qua cùng pipeline | Tạo chuỗi theo ngày, đánh giá trên lịch sử horizon 7 ngày |

```mermaid
flowchart LR
    CSV[sales.csv] --> R[Phát lại theo OrderDate]
    R --> K[Kafka / Redpanda]
    K --> B[Spark Streaming · Delta Bronze]
    B --> S[Spark Streaming · Delta Silver]
    S --> Q[Quarantine và DQ audit]
    L[Product / Store / Customer / FX CSV] --> D[Spark batch dimensions]
    D --> G[Delta Gold · mô hình sao và KPI]
    S --> G
    G --> E[Export Parquet]
    E --> BI[DuckDB + Streamlit]
    E --> M[Chronos CPU / backtest]
    M --> BI
    PG[PostgreSQL · chính sách giao] --> DBZ[Debezium / Kafka Connect]
    DBZ --> KC[Apache Kafka · CDC topic]
    KC --> CB[Spark Streaming · Delta Bronze CDC]
    CB --> I[Iceberg · chính sách hiện hành]
    I --> E
    A1[Airflow DAG streaming] -.-> B
    A1 -.-> S
    A1 -.-> CB
    A1 -.-> I
    A2[Airflow DAG batch] -.-> D
    A2 -.-> G
```

## 2. Roadmap theo thứ tự làm

| Giai đoạn | Đầu vào | Đầu ra | Xong khi |
|---|---|---|---|
| 0 · Môi trường | Stack lớp, Docker Desktop, uv | Spark và Airflow sẵn sàng, nhật ký `STACK OK` | Dựng được stack ở cấu hình dự kiến dùng để demo |
| 1 · Nguồn | Contoso CSV | File phát lại theo tháng, báo cáo khảo sát dữ liệu | Biết mức chi tiết mỗi dòng, key, event time, lược đồ, hướng tỷ giá và số dòng |
| 2 · Streaming | JSON trong Kafka | Bronze, Silver, quarantine, checkpoint, audit | Thử dừng giữa chừng rồi phát lại, không thiếu hoặc trùng khóa |
| 3 · Gold | Silver và bảng tra CSV | Dimensions, fact, 3 bảng KPI, Parquet | Nạp batch hai lần và đối soát kết quả không đổi |
| 3B · CDC/Iceberg | PostgreSQL WAL → Debezium → Apache Kafka | Delta Bronze CDC, Trạng thái hiện tại trong Iceberg và snapshots | Quan sát đủ `r/c/u/d`, phát lại giữ kết quả và truy vấn được snapshot cũ |
| 4 · Điều phối và CI/CD | Các ứng dụng Spark, DAG, tests | Hai DAG, artifact theo tag, lần triển khai môi trường thử nghiệm | Graph đúng, thử lại được, chạy lại cùng ngày cho cùng kết quả |
| 5 · Phân tích kinh doanh | Parquet Gold và audit | Bảng điều khiển, biểu đồ, 3 nhận định có số | Từng biểu đồ trả lời một câu hỏi kinh doanh |
| 6 · Dự báo | Gold theo ngày 6 tháng | So sánh mô hình, forecast P10/P50/P90, hồ sơ mô hình | Có điểm tập chọn mô hình và tập kiểm tra và lý do chọn mô hình |
| 7 · Bảo vệ | Repo, dữ liệu mẫu, bằng chứng | Trình diễn chạy lại và tối đa 5 slide | Phần chính đạt bảng kiểm, demo gói trong 6 phút |

- **B27** hoàn thành 0–1, ghi được Bronze, có ít nhất 4 luật Silver kèm số dòng và bản vẽ mô hình sao
- **B28** hoàn thành luồng Delta, hai DAG và bảng điều khiển tối thiểu · Sau khi core ổn định, chạy lượt CDC/Iceberg và CI/CD theo cùng bảng kiểm dự án
- **B29** demo core trước, dùng trang Kinh doanh và Dự báo để trình bày phần mở rộng đã có kết quả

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
- `net_local` giữ tên cũ để đối soát phát lại · Đã xác nhận `NetPrice` là giá cơ sở USD, tổng này không trộn tiền tệ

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

- Đo lại bằng Spark qua `bash scripts/spark.sh /app/jobs/profile_source.py`, kết quả ở `artifacts/profile/spark.json`
- Sổ tay notebook để xem cùng truy vấn trong Jupyter nằm ở `notebooks/01_source_exploration.ipynb`

### 1.3 · Đọc code

- `csv.DictReader` đọc nguồn theo tên cột, một dòng mỗi vòng lặp
- `duckdb.read_csv(...).create_view(...)` cho phép truy vấn trực tiếp file nhỏ sau khi cắt
- `COUNT(DISTINCT (OrderKey, LineNumber))` kiểm khóa kép
- `SHA-256` giúp biết có đang dùng đúng bản nguồn lúc kiểm thử hay không
- Các bảng dimension CSV dùng cho Giai đoạn 3 · Đã xác nhận tỷ giá là USD → tiền địa phương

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

- Đã có script chạy cả bài khởi động lại bằng `uv run python scripts/check_live.py`, kết quả ở `artifacts/evidence/live.json`

## Kiểm tra code

```bash
uv run ruff check .
uv run ruff format --check .
uv run pytest -q
```

- `artifacts/logs/` giữ nhật ký các lượt chạy
- `artifacts/evidence/` giữ kết quả JSON kiểm tra và so sánh phát lại
- Gold, Airflow và bảng điều khiển có hướng dẫn chạy thật bên dưới
- CDC, Iceberg, lịch sử sáu tháng và backtest đã có kết quả thực tế trong các mục bên dưới

## Giai đoạn 3 · Dimension, Gold và xuất dữ liệu

### 3.1 · Kiểm đầu vào

```bash
cd ~/Documents/Coder/contoso-retail-lakehouse
uv sync --locked
cat artifacts/evidence/core.json
ls data/raw/D/{product,store,customer,currencyexchange}.csv
```

- Silver có 41.583 dòng và 41.583 khóa `(order_key, line_number)`
- Không có dòng Silver vi phạm luật, số lượng bán là 129.904
- Nếu thiếu bảng, làm Giai đoạn 0–2 trước, không tạo bảng Gold rỗng để bỏ qua lỗi

### 3.2 · Xác nhận cách tính tiền

- Bộ Contoso này giữ `UnitPrice`, `NetPrice`, `UnitCost` theo giá cơ sở USD
- `ExchangeRate` là chiều **USD → tiền địa phương**, khớp ngày và `CurrencyCode`
- Doanh thu USD = `quantity × net_price`
- Giá vốn USD = `quantity × unit_cost`
- Lãi gộp USD = doanh thu USD − giá vốn USD
- Doanh thu địa phương = doanh thu USD × tỷ giá USD → địa phương
- Biên lãi = tổng lãi gộp / tổng doanh thu, không lấy trung bình biên lãi từng dòng
- Kiểm vòng quy đổi `USD → địa phương → USD`, sai số tối đa cho phép là 0,00001
- Khóa `net_local` trong báo cáo Giai đoạn 0–2 giữ tên cũ để tương thích, thực chất là tổng giá cơ sở USD của bộ dữ liệu này
- Đối chiếu cách sinh dòng tại [Engine.cs của SQLBI](https://github.com/sql-bi/Contoso-Data-Generator-V2/blob/main/DatabaseGenerator/Engine.cs), phần lấy tỷ giá, tạo giá sản phẩm và `BuildSaleItems`

### 3.3 · Chạy từng bước bằng Spark trên máy

```bash
# Chạy một ứng dụng Spark mỗi lần, chưa mở Airflow
docker compose up -d redpanda
mkdir -p artifacts/logs

# CSV → Bronze dimension → Silver dimension → Gold dimension
bash scripts/spark.sh /app/jobs/batch.py \
  --namespace core --step dimensions \
  > artifacts/logs/dimensions.log 2>&1

# Silver sales + dimension + tỷ giá → fact và KPI
bash scripts/spark.sh /app/jobs/batch.py \
  --namespace core --step gold \
  > artifacts/logs/gold.log 2>&1

# Kiểm khóa, số tiền, FK và Delta time travel
bash scripts/spark.sh /app/jobs/batch.py \
  --namespace core --step verify \
  > artifacts/logs/gold_verify.log 2>&1

# Chỉ xuất sau khi đối soát đạt
bash scripts/spark.sh /app/jobs/batch.py \
  --namespace core --step export \
  > artifacts/logs/gold_export.log 2>&1

cat artifacts/evidence/gold_core.json
cat data/exports/core/manifest.json
```

- Có thể chạy cả bốn bước bằng `bash scripts/spark.sh /app/jobs/batch.py --namespace core --step all`
- Dòng `HOÀN THÀNH: <bước>` trong log xác nhận bước đã kết thúc
- Manifest ghi kỳ dữ liệu, số dòng fact, mã ứng dụng và version Delta dùng cho từng bảng xuất
- Lệnh trả mã lỗi khác 0 thì đọc log và sửa trước khi chạy bước kế tiếp
- Chạy trực tiếp dùng `local[2]`, driver 1 GB, 2 shuffle partition
- Khi đã mở Airflow, dùng DAG ở mục 4 thay cho chạy thêm `spark.sh`

### 3.4 · Code xử lý ở đâu

| Hàm trong `jobs/batch.py` | Việc làm | Đầu ra |
|---|---|---|
| `load_dimensions` | Đọc CSV, kiểm khóa, sinh surrogate key, thêm Unknown `-1`, `MERGE` dimension | `dim_product`, `dim_store`, `dim_customer`, `dim_date`, `silver/fx_daily` |
| `build_gold` | Join bằng mã gốc, lấy khóa thay thế, tính tiền và thời gian giao | Fact và 3 bảng KPI |
| `verify` | Kiểm khóa hai chiều với Silver, FK, FX, tổng KPI và đọc Delta version 0 | `artifacts/evidence/gold_core.json` |
| `export` | Ghi Parquet vào thư mục mới rồi đổi manifest bằng `os.replace` | Snapshot cho DuckDB/Streamlit |

- `--namespace core` chọn vùng bảng và nơi xuất dữ liệu
- `--business-date 2024-01-02` chỉ thay lát fact của ngày đó bằng Delta `replaceWhere`
- Không truyền ngày thì dựng lại fact từ toàn bộ Silver của namespace
- Các bảng KPI được tính lại trên toàn bộ fact, giữ cả những ngày đã nạp trước đó
- Dimension hiện tại dùng SCD Type 1, cập nhật thuộc tính hiện hành, chưa lưu lịch sử thay đổi thuộc tính
- Surrogate key là hash 63 bit từ tên dimension và mã nguồn, ổn định khi chạy lại
- Kênh `Online` được gán từ `StoreKey=999999`, các cửa hàng còn lại là `Store`
- `dim_date` phủ 2023–2026, khi mở rộng dữ liệu cần nới khoảng ngày và kiểm lại ngày giao
- Một dòng fact là một dòng hàng, chỉ số giao hàng cũng tính theo dòng hàng
- `fact_sales_star` là fact chuẩn chỉ giữ khóa thay thế, khóa dòng hàng và số đo
- `fact_sales_line` giữ bản rộng để đối soát và cho app đọc nhanh, các join dimension dùng surrogate key
- `verify` kiểm cả `order_date_key` và `delivery_date_key` cùng tham chiếu `dim_date`, không có ngày bị mồ côi

```mermaid
erDiagram
    DIM_DATE ||--o{ FACT_SALES_LINE : order_date_key
    DIM_DATE ||--o{ FACT_SALES_LINE : delivery_date_key
    DIM_PRODUCT ||--o{ FACT_SALES_LINE : product_key
    DIM_STORE ||--o{ FACT_SALES_LINE : store_key
    DIM_CUSTOMER ||--o{ FACT_SALES_LINE : customer_key
```

| Bảng dưới `data/lakehouse/core/gold/` | Mức chi tiết | Chỉ số |
|---|---|---|
| `fact_sales_star` | Đơn × dòng hàng | Khóa thay thế, hai khóa ngày, số lượng và tiền USD |
| `fact_sales_line` | Đơn × dòng hàng | Bản rộng phục vụ app, gồm thuộc tính và tiền địa phương |
| `daily_store_sales` | Ngày × cửa hàng × kênh | Số dòng, số lượng, doanh thu, lãi, biên lãi |
| `daily_category_sales` | Ngày × nhóm hàng × kênh | Số dòng, số lượng, doanh thu, lãi, biên lãi |
| `daily_channel_delivery` | Ngày × kênh | Số dòng, P50/P90 gần đúng bằng Spark |

### 3.5 · Kiểm nạp lại một ngày

```bash
cp artifacts/evidence/gold_core.json artifacts/evidence/gold_before.json

bash scripts/spark.sh /app/jobs/batch.py \
  --namespace core --step gold --business-date 2024-01-02
bash scripts/spark.sh /app/jobs/batch.py --namespace core --step verify

# Lặp cùng ngày để kiểm tính bất biến
bash scripts/spark.sh /app/jobs/batch.py \
  --namespace core --step gold --business-date 2024-01-02
bash scripts/spark.sh /app/jobs/batch.py --namespace core --step verify
```

- Sau hai lượt vẫn có 41.583 dòng, 129.904 sản phẩm
- Doanh thu vẫn là `34734071.2966` USD, lãi gộp `19416312.6966` USD
- Version Delta tăng, số dòng và chỉ số business giữ nguyên
- `time_travel_version=0` cho biết bước kiểm đã đọc bản fact đầu tiên
- Trong Airflow, `scripts/validate_airflow.py` tự chạy phép so sánh này và lưu mã từng lượt


## Giai đoạn 3B · PostgreSQL, Debezium và Iceberg

### Đầu vào và đầu ra

- Nguồn `contoso_ops.public.store_delivery_policy`, một dòng cho mỗi `store_id`
- Chính sách mô phỏng cho cửa hàng 10, 20, 999999, độc lập với doanh số lịch sử
- PostgreSQL WAL dùng `pgoutput`, Debezium phát JSON vào Apache Kafka KRaft
- Spark Structured Streaming ghi Delta Bronze trước, đọc Bronze rồi `foreachBatch` cập nhật Iceberg
- Bảng đích `iceberg.cdc.store_delivery_policy_current`, format version 2
- Đầu ra gồm chính sách hiện hành, tombstone nghiệp vụ, sự kiện, snapshot và Parquet cho app

### Chuẩn bị và chạy nghiệm thu

```bash
cd ~/Documents/Coder/contoso-retail-lakehouse
uv sync --locked
docker pull apache/kafka:4.1.1
docker pull quay.io/debezium/connect:3.4.3.Final

# Script tự chạy luân phiên nguồn và Spark, không xóa volume cũ
uv run python scripts/validate_cdc.py \
  > artifacts/logs/cdc_validation.log 2>&1

cat artifacts/evidence/cdc_validation.json
cat artifacts/evidence/cdc.json
```

- Log cuối phải có `CDC, ICEBERG, TIME TRAVEL VÀ NẠP LẠI: ĐẠT`
- `compose.cdc.yml` dành Kafka tối đa 768 MB, Connect 640 MB, nguồn PostgreSQL 192 MB
- Kafka dùng một partition cho topic chính sách để so thứ tự offset trong bài demo
- Init container chỉ cấp quyền cho volume Kafka mới của project
- Tài khoản/mật khẩu mẫu trong cấu hình chỉ dùng cho dữ liệu demo local, REST Connect chỉ mở tại `127.0.0.1:8083`
- Không chạy cùng notebook, Airflow và luồng bán hàng khi đang thu CDC trên Mac 8 GB

### Script làm lần lượt

1. Dừng các service nặng thuộc project, mở Kafka và PostgreSQL nguồn
2. Chạy `infra/cdc/schema.sql`, tạo role replication, publication và ba policy ban đầu
3. Đăng ký cấu hình từ `infra/cdc/connector.example.json`, đợi connector và task `RUNNING`
4. Đợi snapshot `r` khớp nguồn rồi dừng Connect/PostgreSQL, giữ broker
5. Spark ghi Bronze và MERGE Iceberg, lưu snapshot trước thay đổi
6. Mở nguồn lại, chạy `scenario.sql`: thêm 30, sửa SLA của 10, xóa 20, thêm `sla_note`
7. Đợi Kafka có đủ thay đổi, dừng nguồn và chạy tiếp đúng hai checkpoint cũ
8. Đối chiếu PostgreSQL với các policy còn hiệu lực trong Iceberg
9. Đọc snapshot cũ để thấy cửa hàng 10 còn SLA 2 và cửa hàng 20 chưa bị xóa
10. Áp dụng lại Bronze, kiểm toàn bộ trạng thái và offset không đổi

- Kết quả cuối có ba policy còn hiệu lực, một dòng đánh dấu xóa
- Sự kiện `d` giữ `is_deleted=true`, không xóa mất offset cuối cùng
- MERGE chỉ nhận offset lớn hơn, mỗi batch lấy thay đổi cuối cho từng cửa hàng
- Sự kiện Kafka có value null vẫn giữ trong Bronze để đếm tombstone
- Callback dùng chính SparkSession của microbatch, các bước đọc lại gọi `refreshTable` để lấy metadata Iceberg mới
- `snapshot.mode=always` phục vụ diễn tập lặp lại, vì vậy `r` có thể lớn hơn số cửa hàng

### Chạy cùng ứng dụng qua Airflow

```bash
# Chạy sau khi luồng lịch sử đã hoàn tất
uv run python scripts/validate_extra_dags.py \
  > artifacts/logs/extra_dags.log 2>&1
cat artifacts/evidence/extra_airflow_runs.json
```

- `contoso_cdc`: `stream → verify → export`, cùng pool Spark một slot
- Script kiểm tiếp DAG `stack_check`, luân phiên Kafka CDC và Redpanda
- Kết quả thực tế: DAG CDC success 119,3 giây, stack_check success 63 giây
- Trang **Vận hành CDC** xem SLA hiện hành, `r/c/u/d`, timeline và snapshot
- Ngày lọc doanh thu không áp vào chính sách hiện hành


## Giai đoạn 4 · Airflow và CI/CD

### 4.1 · Mở đúng nhóm dịch vụ trên M3 8 GB

```bash
# Dùng trong terminal hiện tại
dc() { docker compose -f docker-compose.yml -f compose.mac.yml "$@"; }

# Tạo thư mục trước để Airflow ghi được kết quả
mkdir -p artifacts data/lakehouse data/exports data/checkpoints logs
chmod -R a+rwX artifacts data/lakehouse data/exports data/checkpoints logs

dc up -d airflow-apiserver airflow-scheduler airflow-dag-processor spark-worker
dc ps

dc exec -T airflow-scheduler airflow pools set \
  spark_one_job 1 'Một Spark job mỗi lần'
dc exec -T airflow-scheduler airflow dags list-import-errors
```

- Các image Spark/Airflow phải đã build ở Giai đoạn 0
- Compose tự khởi động PostgreSQL metadata, Spark master và Redpanda theo dependency
- Không mở thêm Jupyter, Console hay luồng CDC khi đang kiểm hai DAG
- `No data found` ở lệnh kiểm import nghĩa là không có lỗi DAG
- `compose.mac.yml` đặt parallelism 1, mỗi DAG chỉ một task đang chạy
- Mọi Spark task dùng pool `spark_one_job` một slot, driver 768 MB, executor 512 MB, 1 core
- Bộ đo thực tế lưu ở `artifacts/evidence/resources_airflow.txt`, chạy `docker stats --no-stream` để xem mức dùng hiện tại
- Các giới hạn này dành cho 41.583 dòng demo, không phải cấu hình chạy production hoặc toàn bộ dataset cùng lúc

### 4.2 · Hai DAG và thứ tự chạy

```mermaid
flowchart LR
    K[Kafka] --> S[kafka_bronze_silver]
    S --> Q[quality]
    D[dimensions] --> G[gold]
    G --> V[verify]
    V --> E[export]
    Q -. Chờ thành công rồi kích hoạt batch .-> D
```

| DAG | File | Tham số |
|---|---|---|
| `contoso_streaming` | `dags/contoso_streaming.py` | `namespace`, `topic`, mode `once` |
| `contoso_batch` | `dags/contoso_batch.py` | `namespace`, `business_date` |

- `pipeline.py` là Spark Structured Streaming, chế độ `once` dùng `availableNow` để xử lý hết offset hiện có rồi trả tài nguyên
- Chế độ live vẫn chạy trực tiếp như Giai đoạn 2, không giữ task Airflow vô hạn trên laptop
- DAG batch có lịch 02:00 UTC, giới hạn khoảng demo tháng 01/2024, `catchup=False`
- Nạp bù thủ công phải truyền `business_date`, không dùng ngày hiện tại của máy
- Mỗi task thử lại 1 lần sau 15 giây, dùng `SparkSubmitOperator` gửi ứng dụng lên `spark://spark-master:7077`
- `max_active_runs=1` ngăn hai lượt của cùng DAG chạy chồng, pool ngăn task Spark của hai DAG tranh bộ nhớ
- Hai DAG trên xử lý bán hàng, DAG `contoso_cdc` điều phối riêng luồng Iceberg qua cùng pool

```bash
dc exec -T airflow-scheduler airflow dags unpause contoso_streaming --yes
dc exec -T airflow-scheduler airflow dags unpause contoso_batch --yes

dc exec -T airflow-scheduler airflow dags trigger contoso_streaming \
  --conf '{"namespace":"core","topic":"contoso.sales.core"}'

# Đợi DAG streaming success trên giao diện trước khi chạy lệnh này
dc exec -T airflow-scheduler airflow dags trigger contoso_batch \
  --conf '{"namespace":"core","business_date":"2024-01-02"}'
```

- Airflow: `http://127.0.0.1:8085`, chọn DAG → lượt chạy → task → Logs
- Spark master: `http://127.0.0.1:8081`, xem tên ứng dụng, mã `app-...`, trạng thái `FINISHED`
- Spark worker: `http://127.0.0.1:8082`, xem executor
- Spark driver: `http://127.0.0.1:4040`, chỉ có khi ứng dụng đang chạy
- Nhật ký Airflow nằm trong `logs/dag_id=.../run_id=.../task_id=.../`

### 4.3 · Tự chạy nghiệm thu hai DAG

```bash
uv run python scripts/validate_airflow.py \
  > artifacts/logs/airflow_validation.log 2>&1

cat artifacts/evidence/airflow_runs.json
cat artifacts/evidence/gold_core.json
```

- Script chạy streaming một lượt, batch hai lượt cùng ngày `2024-01-02`
- Lượt batch đầu trên máy này mất khoảng 9 phút 31 giây cho bốn ứng dụng Spark, để terminal chạy đến khi script kết thúc
- Đợi từng DAG thành công rồi mới chạy tiếp, không tạo job song song
- So số dòng, số lượng, doanh thu, lãi và số dòng dimension với báo cáo trước khi chạy
- Có task lỗi hoặc số liệu thay đổi thì script dừng và trả lỗi
- Không xóa checkpoint khi thử lại task
- Nếu đổi namespace thì cần nạp streaming và Gold đầy đủ cho namespace đó trước

### 4.4 · CI và gói phát hành

```bash
uv sync --locked --python 3.11
uv run ruff check .
uv run ruff format --check .
uv run pytest -m 'not integration' -q
docker compose -f docker-compose.yml -f compose.lite.yml \
  -f compose.mac.yml config --quiet

# Kiểm thêm dữ liệu thật và 11 trang Streamlit
uv run pytest -q
```

- `.github/workflows/ci.yml` chạy khi push, pull request hoặc kích hoạt thủ công
- CI kiểm Ruff, pytest phần không cần dataset và cấu hình Compose
- Job integration trên GitHub tự build Spark, kiểm Kafka/Delta với fixture, kiểm Debezium/Iceberg rồi triển khai thử gói app
- Các DAG Airflow đã chạy thật tại máy, gồm streaming, batch, CDC và stack_check
- `.github/workflows/release.yml` kiểm mã và đóng gói khi có tag `v*` hoặc nhập version thủ công
- Gói chứa code, DAG, cấu hình, Dockerfile, tài liệu và `uv.lock`, kèm manifest SHA-256
- Không đóng gói `.env`, dataset, checkpoint hay log
- Remote là repo GitHub của project, theo dõi kết quả của từng commit trong tab Actions

### 4.5 · Thử triển khai gói tại máy

```bash
# Mỗi version dùng một lần, lần sau đổi thành stage35-v2
uv run python scripts/release.py package --version stage35-v1
uv run python scripts/release.py deploy --version stage35-v1

cat artifacts/evidence/deploy_manifest.json
cat artifacts/staging/stage35-v1/smoke.log
```

- `deploy` kiểm SHA-256 trước khi giải nén vào `artifacts/staging/<version>`
- Chạy pytest từ chính mã đã giải nén, gồm kiểm app với dữ liệu Gold đã xuất
- Staging dùng symlink đọc chung `data/`, không khởi động stack mới hay ghi vào bảng demo
- `deploy_manifest.json` chỉ ghi trạng thái `passed` sau khi kiểm thử đạt
- Đây là kiểm triển khai mã app tại máy, chưa phải triển khai hạ tầng production
- Giữ gói cũ để mở lại mã đã kiểm tra, không hạ version bảng hoặc xóa checkpoint khi đổi mã
- Chạy bộ lệnh định dạng sau khi sửa code, Ruff giữ các dòng trống đã chia nhóm trong hàm


## Giai đoạn 5 · Bảng điều khiển và business insight

### Mở app

```bash
cd ~/Documents/Coder/contoso-retail-lakehouse
uv sync --locked
uv run streamlit run dashboard/app.py --server.address 127.0.0.1
```

- Mở `http://127.0.0.1:8501`, chọn trang trong ô **Nội dung** bên trái
- Cần hoàn thành Gold và export trước, đầu vào là `data/exports/core/manifest.json`
- App đọc Parquet bằng DuckDB, không cần mở Spark, Airflow hay Power BI
- Khi batch đã chạy xong, dừng nhóm Spark/Airflow để nhả RAM
- Tất cả trang theo bộ lọc ngày đặt và kênh bán, phần chất lượng dùng toàn snapshot và ghi rõ trên trang
- Ô tiền lớn dùng `M` là triệu USD, dấu hỏi cho biết giá trị đầy đủ

### Chín trang và cách đọc

| Trang | Biểu đồ | Chỉ số / câu hỏi |
|---|---|---|
| Bán hàng | Đường doanh thu, bar top cửa hàng | Kênh nào đóng góp lớn, doanh thu tập trung ở đâu |
| Xu hướng | Đường MA7, stacked area, heatmap lịch theo tuần | Đơn hàng hay AOV tạo chênh lệch, ngày nào bán tốt |
| Sản phẩm | Treemap danh mục → hãng → sản phẩm, Pareto hai trục, donut ABC | Cần bao nhiêu sản phẩm để tạo 80% doanh thu |
| Khách hàng | Bubble recency/frequency/monetary, đường Lorenz, box plot giá trị đơn | Doanh thu phụ thuộc nhóm khách nào, ai mua nhiều đơn trong kỳ |
| Thị trường | Stacked bar quốc gia/kênh, heatmap tỷ trọng nhóm hàng, bubble quy mô/biên lãi | Cơ cấu hàng và đóng góp Online khác nhau thế nào |
| Chiết khấu | Waterfall, bar theo mức giảm, violin kèm box | Chiết khấu làm thay đổi tiền và phân bố biên lãi ra sao |
| Biên lãi | Scatter doanh thu/biên lãi theo nhóm hàng | Nhóm doanh thu cao nào có biên lãi thấp |
| Giao hàng | Bar P50/P90, histogram, bar tỷ lệ trong/quá ngưỡng | Đuôi giao lâu ở đâu, bao nhiêu đơn vượt ngưỡng giả định |
| Chất lượng dữ liệu | Bảng đối soát và bar theo luật | Dòng nào được giữ, loại, trùng hoặc vi phạm nhiều luật |

- Mỗi trang có nhận định tính lại theo dữ liệu đang lọc, bảng chi tiết và nút tải CSV
- Các trang mới có phần mở rộng **Cách tính**, ghi mẫu số và giới hạn đọc số
- Trang Sản phẩm cho chọn top 10–100, bảng ABC vẫn tính trên toàn bộ sản phẩm đang lọc

### Công thức chính

| Chỉ số | Cách tính | Lưu ý |
|---|---|---|
| Doanh thu | `Σ(quantity × net_price)` | Nguồn Contoso này dùng giá cơ sở USD |
| Lãi gộp | `Σ(revenue_usd − cost_usd)` | Chưa trừ chi phí vận hành |
| Biên lãi | `Σ(lãi gộp) / Σ(doanh thu)` | Không trung bình tỷ lệ từng dòng |
| Số đơn | `nunique(order_key)` | Một đơn nhiều dòng vẫn là một đơn |
| AOV | `Σ(doanh thu) / số đơn` | Không chia cho số dòng |
| Sản phẩm / đơn | `Σ(quantity) / số đơn` | Đây là số đơn vị sản phẩm, không phải số SKU |
| MA7 | Bình quân doanh thu 7 ngày liên tiếp | Chỉ tính khi đủ 7 ngày |
| Tăng trưởng 7 ngày | `7 ngày cuối / 7 ngày trước − 1` | Chọn tối thiểu 14 ngày, mẫu số 0 thì không tính % |
| Hiệu ứng số đơn | `(O1 − O0) × AOV0` | Phân rã số học theo thứ tự số đơn trước |
| Hiệu ứng AOV | `O1 × (AOV1 − AOV0)` | Hai phần cộng đúng bằng thay đổi doanh thu |
| Tỷ trọng thị trường | Doanh thu quốc gia / doanh thu toàn tập lọc | Quốc gia từ hồ sơ khách, không khẳng định là địa chỉ giao |
| Mua lặp lại trong kỳ | Khách có ≥2 đơn / khách có mua | Chưa phải retention rate |
| Recency | Cuối kỳ lọc − lần mua cuối trong kỳ | Không dùng ngày máy để tính lịch sử 2024 |
| Frequency / Monetary | Số đơn / tổng chi tiêu của khách trong kỳ | Không gọi khách một đơn là khách mới |
| ABC | Cộng dồn sản phẩm đến 80%, tiếp đến 95%, còn lại | Sản phẩm chạm ngưỡng giữ ở nhóm đang cộng |
| Chiết khấu | `Σ(quantity × unit_price) − doanh thu` | Mọi giá đều là USD |
| Chiết khấu có trọng số | Tổng chiết khấu / tổng giá trị niêm yết | Không trung bình % từng dòng |
| P50/P90 | Phân vị từ dữ liệu thời gian giao gốc | Không trung bình phân vị của các ngày |
| Tỷ lệ quá ngưỡng | Số đơn quá ngưỡng / số đơn | Ngày giao đơn lấy ngày giao trễ nhất trong các dòng |

### Hai phép thử tương tác

- **Chiết khấu**: kéo số điểm % muốn giảm, app tính phần tiền có thể thu hồi trong giả định
- Mỗi dòng chỉ giảm tối đa mức đang chiết khấu, dòng không giảm giá không tạo phần tiền thu hồi
- Giữ nguyên số lượng và giá vốn, chưa mô hình hóa khách giảm mua khi tăng giá
- **Giao hàng**: kéo ngưỡng 0–10 ngày để xem số đơn, tỷ lệ và doanh thu gắn với đơn vượt ngưỡng
- Ngưỡng này do người xem đặt để phân tích, chưa phải SLA chính thức từ luồng CDC
- Doanh thu gắn với đơn vượt ngưỡng không đồng nghĩa doanh thu bị mất

### Số liệu từ toàn tháng 01/2024

| Phát hiện | Số liệu | Hướng kiểm tiếp |
|---|---|---|
| Có 17.354 đơn từ 15.246 khách | AOV 2.001,50 USD, 7,49 đơn vị sản phẩm/đơn | So AOV với số đơn khi giải thích biến động |
| Top khoảng 10% khách tạo 40,59% doanh thu | 1.525 khách | Theo dõi mức tập trung, chưa suy ra CLV |
| 12,42% khách có ít nhất hai đơn trong kỳ | Chỉ quan sát trong tháng | Cần thêm lịch sử để phân tích retention/churn |
| 622/2.481 sản phẩm tạo ít nhất 80% doanh thu | Top 30 chỉ tạo 14,74% | Không suy rằng chỉ vài SKU quyết định toàn bộ doanh số |
| Tổng chiết khấu là 2,19 triệu USD | 5,93% giá trị niêm yết | Tách cơ cấu nhóm hàng và mức giảm trước khi đánh giá ưu đãi |
| Giảm chiết khấu 1 điểm % theo giả định | Tăng lãi gộp khoảng 226.085 USD | Chưa tính phản ứng nhu cầu, không coi là forecast |
| 7 ngày cuối tăng 4,03% so với 7 ngày trước | 7,36 triệu so với 7,07 triệu USD | Xem phần đóng góp số đơn và AOV trên trang Xu hướng |
| Online có 3.127 đơn giao quá 3 ngày | 29,58% số đơn Online, gắn với 6,35 triệu USD doanh thu | Phân tích tiếp phân bố giao, không gọi đây là doanh thu mất |

- Contoso là dữ liệu mô phỏng, không dùng một tháng để kết luận mùa vụ dài hạn hoặc quan hệ nhân quả
- Lãi gộp khác lợi nhuận ròng, khách mua lặp lại khác khách quay lại theo cohort

### Xuất bảng để đối chiếu

```bash
uv run python scripts/report_business.py --namespace core
cat artifacts/evidence/business_expanded.json
```

- CSV nằm trong `artifacts/business/core/<snapshot_id>/`
- Gồm `daily.csv`, `products_abc.csv`, `customers.csv`, `geography.csv`, `discounts.csv`, `delivery_threshold_3d.csv`
- Báo cáo JSON giữ snapshot nguồn, kỳ dữ liệu, KPI, mức tập trung và kịch bản chiết khấu
- Nút tải CSV của từng trang xuất bảng tổng hợp, nút cuối app xuất các dòng đang lọc

### Code và cấu hình máy

- `dashboard/data.py`: đọc 22 cột cần dùng, DuckDB 2 thread, giới hạn 256 MB
- `dashboard/business.py`: công thức theo ngày, đơn, khách, sản phẩm, thị trường và chiết khấu
- `dashboard/views.py`: vẽ các trang mới, công thức và nhận định
- `dashboard/app.py`: chọn trang, lọc dữ liệu, KPI chung và các trang gốc
- Chỉ tính/vẽ trang đang mở, không chạy đồng thời 11 dashboard
- Bubble khách lấy mẫu cố định tối đa 2.000 điểm, KPI và bảng vẫn dùng toàn bộ dữ liệu
- Cache theo đường dẫn snapshot, bản xuất mới không dùng lại dữ liệu cũ
- Cấu hình này dành cho 41.583 dòng demo trên M3 8 GB, khi tăng dữ liệu cần đẩy thêm tổng hợp xuống DuckDB

```bash
uv run ruff check .
uv run ruff format --check .
uv run pytest -q
curl --fail http://127.0.0.1:8501/_stcore/health
```

- Có 23 bài kiểm thử, gồm công thức, fixture, lịch đánh giá, dự báo và AppTest cho 11 trang
- Kiểm thêm bộ lọc một ngày/kênh Online, bỏ hết kênh và các phép chia mẫu số 0
- Health trả `ok` khi server đang mở

## Giai đoạn 6 · Dự báo sáu tháng trên CPU

### Mục tiêu và điều kiện bắt đầu

- Dự báo số lượng bán mỗi ngày cho 5 nhóm hàng trong 7 ngày tiếp theo
- Dùng kết quả để theo dõi nhóm có lượng bán dự kiến cao, khoảng bất định lớn hoặc sai số cao
- Đây là dự báo lượng bán, chưa phải hệ thống tối ưu đặt hàng vì nguồn không có tồn kho và lead time nhập hàng
- Đầu vào là Gold history 01–06/2024, không đọc trực tiếp CSV vào model
- Đầu ra gồm chuỗi đã chốt, backtest, bảng so sánh, số đo tài nguyên và forecast
- Giai đoạn 0–5 phải có Gold core và bản xuất CDC trước khi nghiệm thu cả Giai đoạn 7

```bash
cd ~/Documents/Coder/contoso-retail-lakehouse
mkdir -p artifacts/logs artifacts/evidence

# Chỉ cần làm một lần để cài thêm PyTorch và Chronos
uv sync --locked --group ml --python 3.11

# Kiểm Python và thư viện đang được dùng
uv run --group ml python -c \
  "import sys, torch; print(sys.version); print(torch.__version__)"
```

- `.venv` dùng Python 3.11 ARM64 trên Mac, Spark tiếp tục dùng Python trong Docker
- Giữ `--group ml` trong lệnh ML để uv không gỡ thư viện của nhóm này giữa chừng
- Không chạy hai lệnh backtest song song, không mở Spark/Jupyter khi model đang chạy
- Model dùng CPU 2 thread, batch size 2, tối đa 5 chuỗi và 112 ngày context
- Mỗi model chạy trong tiến trình riêng, kết thúc rồi mới nạp model tiếp theo
- Bộ kiểm đầu ra yêu cầu peak RAM của từng tiến trình model không quá 2.048 MiB
- Peak model không phải tổng RAM của cả máy, vẫn cần chừa RAM cho macOS và Docker

```mermaid
flowchart LR
    G[Gold history · 201510 dòng] --> P[prepare · 5 nhóm × 182 ngày]
    P --> B[Backtest · 4 validation + 4 test]
    B --> C[Chọn bằng validation + RAM]
    C --> F[Forecast · 5 nhóm × 7 ngày]
    B --> V[So lỗi, tốc độ, RAM, dải dự báo]
    F --> D[Streamlit · Dự báo và mô hình]
    V --> D
```

### 6.1 · Nạp lịch sử qua pipeline thật

```bash
uv run python scripts/backfill_history.py \
  > artifacts/logs/history_backfill.log 2>&1

cat artifacts/evidence/history_backfill.json
cat artifacts/evidence/gold_history.json
```

- Script cắt từng tháng 01–06, phát topic `contoso.sales.history`, chạy Spark rồi mới nạp tháng tiếp
- Namespace `history` có checkpoint riêng, không trộn dữ liệu cài lỗi `dq`
- Có marker theo tháng, chạy lại script tiếp tục phần chưa hoàn thành
- Chỉ dựng Gold/export sau khi nạp đủ sáu tháng
- Đã đối soát 201.510 dòng, 633.287 sản phẩm, đủ 182 ngày và không thiếu khóa dimension
- Doanh thu sáu tháng là 169.098.858,7086 USD, lãi gộp 94.496.320,0086 USD
- `fact_sales_star` là fact chuẩn chỉ giữ khóa dimension và số đo, `fact_sales_line` là bản rộng cho app
- `jobs/publish_star.py` kiểm cả core/history và join `dim_date` hai vai trò mà không làm đổi số dòng

| Tháng | Dòng nguồn cần đối soát |
|---|---:|
| 01/2024 | 41.583 |
| 02/2024 | 51.026 |
| 03/2024 | 25.535 |
| 04/2024 | 15.142 |
| 05/2024 | 35.455 |
| 06/2024 | 32.769 |
| Tổng | 201.510 |

- Nếu đã có đủ history, không cần phát lại sáu tháng chỉ để chạy model
- Marker `history_backfill.json` chỉ cho biết tháng đã nạp, không thay cho kiểm tra bảng đích
- Không xóa bảng, checkpoint hoặc marker riêng lẻ để sửa lỗi rồi coi đó là resume thành công
- Script dừng service nặng của project trước, giữ nguyên volume và dữ liệu các project khác
- Lần đầu phải đợi từng ứng dụng Spark xong, log riêng có dạng `history_2024-02_stream.log`

### 6.2 · Cài nhóm ML và tải model

```bash
uv sync --locked --group ml
uv run --group ml python ml/fetch_models.py \
  > artifacts/logs/fetch_models.log 2>&1
uv run --group ml python ml/prepare.py --namespace history

# Sau khi đã tải đủ, kiểm cache mà không gọi mạng
uv run --group ml python ml/fetch_models.py --offline

cat artifacts/ml/dataset.json
```

- Model, revision và license ghi trong `config/models.json`, không dùng `main` thay cho revision cố định
- Cache trọng số ở `artifacts/models`, không đưa lên Git
- `config/forecast.yml` giữ horizon, cửa sổ quá khứ, cutoff và giới hạn CPU
- Chọn 5 nhóm theo số lượng 01–04, trước các mốc đánh giá
- Bộ chuỗi có 910 dòng: 5 nhóm × 182 ngày, chỉ điền 0 sau khi kiểm đủ ngày trong fact

| File code | Luồng xử lý |
|---|---|
| `ml/settings.py` | Đọc YAML, kiểm giới hạn CPU/batch/context và chặn lịch đánh giá chồng ngày |
| `ml/prepare.py` | Kiểm manifest, gom số lượng từ Gold, chọn top 5 trước kỳ đánh giá, tạo lịch đủ ngày |
| `ml/common.py` | Cắt context theo từng chuỗi, baseline theo tuần và công thức sai số |
| `ml/backend.py` | Nạp đúng revision, chạy CPU, thống nhất tên P10/P50/P90 |
| `ml/backtest.py` | Mỗi model một worker, warmup, dự báo từng cutoff, gom bảng so sánh và chọn model |
| `ml/forecast.py` | Đọc model đã chọn, kiểm cutoff và xuất dự báo sử dụng |
| `scripts/validate_forecasting.py` | Đọc lại Gold và đối chiếu chuỗi, lịch, actual, phân vị, metric và model được chọn |

- `dataset.json` ghi snapshot nguồn, danh sách nhóm và bản cấu hình dùng cho lượt chạy
- `series.parquet` có `series_id`, `ds`, `y`, mỗi dòng là lượng bán của một nhóm trong một ngày
- `series_id` là tên nhóm, `ds` là ngày, `y` là tổng `quantity`
- Không lấy giá, ngày giao hoặc số bán sau cutoff làm đặc trưng

### 6.3 · Backtest rồi xuất dự báo

```bash
# Đợi tất cả Spark job kết thúc, dừng các service nặng trước khi đo
docker compose -f docker-compose.yml -f compose.mac.yml stop \
  airflow-scheduler airflow-dag-processor airflow-apiserver spark-worker spark-master
docker compose -f docker-compose.yml -f compose.cdc.yml stop \
  connect ops-postgres kafka-cdc redpanda

uv run --group ml python ml/backtest.py --namespace history \
  > artifacts/logs/backtest.log 2>&1

uv run --group ml python ml/forecast.py \
  --namespace history --cutoff 2024-06-30 --horizon 7 \
  > artifacts/logs/forecast.log 2>&1

cat artifacts/ml/leaderboard.csv
cat artifacts/ml/selected_model.json
```

- Đầu tiên đọc `artifacts/logs/backtest.log`, phải có đủ bốn dòng `Đã đánh giá: ...`
- Mỗi worker có log riêng tại `artifacts/logs/ml_<model>.log`
- Nếu một worker lỗi, sửa theo log rồi chạy lại backtest, không dùng lẫn kết quả cũ/mới để kết luận
- Đợi backtest và kiểm đầu ra xong rồi mới mở trang dự báo hoặc đóng gói app
- Chạy tuần tự Seasonal Naive(7), Chronos-2 Small, Chronos-3 Mini, Chronos-3 Tiny
- Mỗi model có một tiến trình riêng, PyTorch CPU 2 thread, batch size 2
- Mỗi cutoff đọc tối đa 112 ngày đã quan sát, dự báo 7 ngày
- Validation gồm 4 tuần từ 06/05–02/06, test 4 tuần từ 03/06–30/06/2024
- Không đưa ngày giao, doanh thu tương lai hoặc giá trị sau cutoff vào context
- Giữ nguyên tiêu chí chọn: trong 1 điểm % WAPE tốt nhất trên validation, ưu tiên RAM thấp rồi thời gian inference
- Không đổi tiêu chí sau khi thấy kết quả test

| Phần | Khoảng dữ liệu | Mục đích |
|---|---|---|
| Chọn nhóm | 01/01–30/04/2024 | Chọn 5 nhóm bán nhiều trước thời gian đánh giá |
| Validation | Dự báo 06/05–02/06/2024 | Chọn model, không dùng test để chọn |
| Test | Dự báo 03/06–30/06/2024 | Báo sai số trên phần giữ lại |
| Forecast cuối | Dự báo 01–07/07/2024 | Đầu ra sử dụng, chưa có actual để chấm |

- Ví dụ cutoff `2024-06-23`: chỉ đọc đến hết 23/06, dự báo 24–30/06
- Mỗi split có 4 cutoff × 5 nhóm × 7 ngày = 140 dự báo cho một model
- Tổng backtest có 4 model × 2 split × 140 = 1.120 dòng
- Forecast của cả bốn model có 140 dòng, forecast model được chọn có 35 dòng
- Warmup chạy trước khi bấm giờ inference, thời gian load model ghi riêng
- Cửa sổ context trong adapter lấy từ YAML, không giữ một hằng số riêng trong model

### 6.4 · Đọc bảng so sánh đúng cách

| Chỉ số | Cách tính / cách đọc |
|---|---|
| MAE | Trung bình `abs(P50 - actual)`, đơn vị sản phẩm/ngày/nhóm |
| RMSE | Căn trung bình bình phương lỗi, nhạy với lỗi lớn |
| WAPE | `sum(abs(P50 - actual)) / sum(abs(actual)) × 100`, nhỏ hơn thường tốt hơn |
| Bias | `sum(P50 - actual) / sum(abs(actual)) × 100`, dương là dự báo cao hơn thực tế |
| Coverage | Tỷ lệ actual nằm trong P10–P90, dải này có mục tiêu 80% |
| Pinball | Lỗi phân vị trung bình tại 0,1 / 0,5 / 0,9, nhỏ hơn tốt hơn |
| Độ rộng dải | Trung bình `P90 - P10`, đọc cùng coverage |
| Inference median/P90 | Thời gian sau warmup cho một cutoff của cả 5 nhóm |
| Peak process MiB | Bộ nhớ cực đại của tiến trình, gồm model và thư viện |

- WAPE không có mẫu số khi actual toàn 0, để trống thay vì ghi vô cực hoặc 0 giả
- Không lấy trung bình WAPE các nhóm để thay WAPE chung
- Baseline chỉ có P50, không bịa dải P10/P90 để đủ biểu đồ
- Bảng dưới giữ lượt đo ban đầu, lượt chạy lại xem `artifacts/ml/performance.csv`

| Mô hình | WAPE validation | WAPE test | Peak RAM MiB | Median giây / 5 chuỗi |
|---|---:|---:|---:|---:|
| Seasonal Naive(7) | 11,67% | 10,33% | 110,0 | 0,0012 |
| Chronos-2 Small | 19,31% | 9,74% | 530,5 | 0,0475 |
| Chronos-3 Mini | 12,19% | 9,05% | 622,7 | 0,1486 |
| Chronos-3 Tiny | 12,69% | 9,34% | 520,2 | 0,0901 |

- Baseline được chọn theo validation/RAM, Chronos-3 Mini có WAPE test tốt nhất
- Trang app cho xem forecast của cả bốn model, model học sâu có dải P10–P90 thật
- Baseline chỉ có P50, các ô coverage/pinball của baseline để trống
- Coverage test của ba model học sâu khoảng 93,57–95%, cao hơn mức mục tiêu 80%
- So cả độ rộng dải và coverage, không gọi WAPE là phần trăm dự báo đúng
- Dự báo 01–07/07/2024 chưa có thực tế để chấm, không dùng dữ liệu tương lai giả làm actual

### 6.5 · Kiểm từng đầu ra

```bash
uv run --group ml python scripts/validate_forecasting.py
cat artifacts/evidence/forecast_validation.json

# Xem schema, ngày và vài dòng dự báo
uv run --group ml python - <<'PY'
import pandas as pd

frame = pd.read_parquet('artifacts/ml/forecast.parquet')
print(frame.dtypes)
print('Số dòng:', len(frame))
print(frame[['series_id', 'ds', 'p50']].head(10).to_string(index=False))
print('Từ:', frame['ds'].min(), 'đến:', frame['ds'].max())
PY
```

- Báo cáo phải có `passed: true`, `actuals_match_gold: true`, `metrics_recomputed: true`
- Kiểm đủ khóa model/nhóm/cutoff/ngày, không chỉ đếm tổng số dòng
- Đối chiếu actual trực tiếp với `fact_sales_line` của đúng snapshot Gold history
- Kiểm đúng revision, không NaN/inf ở P50, số lượng không âm, `P10 ≤ P50 ≤ P90`
- Tính lại leaderboard và lỗi theo horizon từ từng dự báo, phát hiện CSV còn sót của lượt cũ
- Chọn lại model từ validation và tài nguyên, kiểm `selection_uses_test: false`
- Kiểm 35 dòng forecast cuối khớp model đã chọn trong bảng dự báo của bốn model

### 6.6 · File kết quả

| File dưới `artifacts/ml` | Nội dung |
|---|---|
| `dataset.json`, `series.parquet` | Snapshot nguồn và chuỗi đã đóng băng |
| `leaderboard.csv` | MAE, RMSE, WAPE, bias, coverage, pinball |
| `performance.csv` | Thời gian load, inference median/P90 và peak RAM |
| `backtest_predictions.parquet` | Thực tế, dự báo, cutoff, split và revision |
| `horizon_metrics.csv` | Sai số theo ngày dự báo thứ 1–7 |
| `forecasts_all_models.parquet` | Dự báo tương lai của cả bốn model |
| `selected_model.json`, `forecast.parquet` | Mô hình đã chọn và đầu ra sử dụng |
| `model_card.md` | Cách đánh giá, lý do chọn và giới hạn |

```bash
uv run --group ml streamlit run dashboard/app.py \
  --server.address 127.0.0.1 --server.port 8501
```

- Mở `http://127.0.0.1:8501`, chọn **Dự báo & mô hình**
- So validation/test, xem RAM và thời gian, lỗi ngày thứ 1–7, actual so với P50 và dải P10–P90
- Chọn model học sâu để xem dải dự báo, baseline giữ P50
- Chọn nhóm khác rồi tải CSV để đối chiếu với `forecasts_all_models.parquet`
- Không chạy model trong Streamlit, app chỉ đọc kết quả đã xuất

### 6.7 · Khi cần sửa cấu hình hoặc xử lý lỗi

| Trường hợp | Cách làm |
|---|---|
| Chưa có `history/manifest.json` | Chạy backfill rồi kiểm `gold_history.json` trước |
| `--offline` báo thiếu model | Chạy fetch một lần có Internet, giữ nguyên revision trong JSON |
| `Cấu hình đã đổi` hoặc snapshot không khớp | Chạy lại toàn bộ backtest rồi forecast và validator |
| Cutoff sớm hơn kỳ chọn model | Dùng cutoff từ 02/06/2024 trở đi, trong phạm vi dữ liệu đã quan sát |
| Muốn đổi context/batch | Sửa YAML, giữ giới hạn cho M3 8GB rồi chạy lại backtest |
| Máy chậm hoặc thiếu RAM | Dừng Spark/Airflow/Jupyter, giảm CPU và batch xuống 1, đọc log model đang chạy |
| Muốn đổi bộ tháng hoặc thêm nhóm | Sửa phần tạo dataset và thiết kế lại lịch đánh giá, không chỉ đổi ngày CLI |
| Đang có một backtest chạy | Đợi xong, không mở lượt thứ hai ghi chung `artifacts/ml` |


## Giai đoạn 7 · CI/CD và bảo vệ

### 7.1 · Đầu vào, đầu ra và thứ tự chạy

- Đầu vào: code, uv.lock, Gold core, bản xuất CDC và bộ kết quả ML đã qua validator
- Đầu ra: log từng bước, gói tar.gz, SHA-256, app staging và biên bản nghiệm thu
- Staging chạy mã từ gói đã giải nén, dùng chung dữ liệu local để tiết kiệm dung lượng
- Đây là triển khai thử trên laptop, chưa phải cloud hoặc cụm HA
- Luồng chạy: kiểm code → kiểm dữ liệu/model → đóng gói → giải nén → test app → kiểm HTTP

### 7.2 · Chạy kiểm thử

```bash
uv run ruff check .
uv run ruff format --check .
uv run pytest -q

# Fixture 500 dòng nằm trong stack và thư mục CI riêng
uv run python scripts/ci_integration.py
uv run python scripts/ci_deploy.py
```

- Fixture phát 553 message gồm 500 dòng, 50 dòng trùng và 3 bản tin lỗi
- Kết quả yêu cầu: Silver/Gold 500 dòng, quarantine 3, tổng tiền khớp nguồn
- Chỉ dọn container/volume có tên ngẫu nhiên của lượt CI, giữ dữ liệu project
- `ci_deploy.py` đóng gói, kiểm SHA-256, giải nén rồi chạy app từ chính mã trong gói
- App smoke kiểm 11 trang, báo rõ trang CDC/ML có dữ liệu hay chỉ có hướng dẫn
- CI trên GitHub chạy unit check, build Spark, kiểm Kafka/Delta, Debezium/Iceberg rồi kiểm triển khai
- Workflow release đóng gói riêng theo tag `v*`, kết quả CI và artifact nằm trên GitHub Actions

- `pytest -m 'not integration'` chạy unit test không cần Gold, dùng trong job `check`
- `pytest -q` tại máy kiểm thêm export và app với Gold core 41.583 dòng
- Fixture CI có dữ liệu riêng trong `work/ci/<run_id>`, không ghi vào bảng core/history đang dùng
- Sau Spark, CI trả quyền fixture về UID/GID của runner để Linux chép được báo cáo
- Không dùng `docker system prune` hoặc xóa mọi volume để dọn một lượt test

### 7.3 · Nghiệm thu đủ hai giai đoạn bằng một lệnh

```bash
# Dùng sau khi đã có Gold core, Gold history, CDC và model cache
uv run --group ml python scripts/validate_stages67.py \
  --offline-models --demo \
  > artifacts/logs/stages67.log 2>&1

tail -n 25 artifacts/logs/stages67.log
cat artifacts/evidence/stages67.json
```

- `--offline-models`: dùng cache đã tải, thiếu file thì dừng và báo lỗi
- `--demo`: phát lại thật 100 bản tin vào core, kiểm Silver và tổng tiền giữ nguyên
- Thêm `--backfill` nếu cần nạp các tháng còn thiếu và dựng lại Gold history
- Lượt chạy tạo version riêng, không ghi đè gói phát hành cũ
- Script dừng service nặng thuộc Contoso trước khi chạy model, không dừng service project khác
- Nếu bước nào lỗi, dừng ngay, biên bản giữ `passed: false` và đường dẫn log của bước đó

| Thứ tự | Việc script thực hiện | Đầu ra cần xem |
|---|---|---|
| 1 | Kiểm Gold core/CDC, dừng service nặng | `stop_heavy_services.log` |
| 2 | Kiểm hoặc tải đúng ba model | `fetch_models.log` |
| 3 | Chạy bốn worker backtest tuần tự | `backtest.log`, các log `ml_<model>` |
| 4 | Xuất forecast từ model được chọn | `forecast.log`, `forecast.parquet` |
| 5 | Đối chiếu ML với Gold và tính lại metric | `forecast_validation.log`, `forecast_validation.json` |
| 6 | Ruff, format, toàn bộ pytest | `ruff_check.log`, `ruff_format.log`, `tests.log` |
| 7 | Nếu có `--demo`, diễn tập phát lại | `defense_replay.log`, `defense_demo.json` |
| 8 | Đóng gói và kiểm SHA-256 | `package.log`, `manifest.json` |
| 9 | Giải nén và chạy test bằng mã trong gói | `deploy.log`, staging `smoke.log` |
| 10 | Mở 11 trang bằng AppTest và chạy server staging | `staged_app.log`, `http.log` |

- Log riêng nằm trong `artifacts/logs/stage67-<thời_gian>-<mã>/`
- Dòng cuối phải có `GIAI ĐOẠN 6–7: ĐẠT`
- `stages67.json` phải có `passed: true`, `forecast.passed: true`, `http.passed: true`
- `app_smoke.pages` đủ 11 trang, `cdc_data_present` và `ml_data_present` đều `true`
- Server staging chỉ mở lúc kiểm rồi tự dừng, app đang dùng tại 8501 được giữ nguyên
- Mỗi bước ghi thời gian riêng, không lấy thời gian inference để đại diện thời gian cả pipeline
- Lượt nghiệm thu nằm trong [reports/verification.json](reports/verification.json), mục `stages67`

### 7.4 · Tự đóng gói và mở bản staging

```bash
# Mỗi lần đóng gói dùng version mới
VERSION="stage67-$(date +%Y%m%d-%H%M%S)"

uv run --group ml python scripts/release.py package --version "$VERSION"
uv run --group ml python scripts/release.py deploy --version "$VERSION"

cat "artifacts/releases/$VERSION/manifest.json"
cat "artifacts/staging/$VERSION/smoke.log"

# Mở app từ đúng mã trong gói, dùng cổng khác app chính
uv run --group ml streamlit run \
  "artifacts/staging/$VERSION/dashboard/app.py" \
  --server.address 127.0.0.1 --server.port 8502
```

- Mở `http://127.0.0.1:8502`, kiểm cả **Vận hành CDC** và **Dự báo & mô hình**
- Ở terminal khác chạy `curl --fail http://127.0.0.1:8502/_stcore/health`, phải trả `ok`
- Nhấn `Ctrl+C` trong terminal mở staging để dừng server
- Gói ở `artifacts/releases/<version>/contoso.tar.gz`, không chứa raw, checkpoint, `.env` hoặc weights
- Bản staging dùng symlink tới data và kết quả ML tại máy, không di chuyển riêng thư mục staging sang máy khác rồi kỳ vọng có dữ liệu
- Muốn quay về mã bản trước, mở app từ version trước, không cần xóa dữ liệu hoặc checkpoint
- Bản trước vẫn đọc dữ liệu hiện hành, đây là quay về phiên bản code, không phải khôi phục snapshot dữ liệu

### 7.5 · CI trên GitHub

- `.github/workflows/ci.yml` chạy khi push `main`, mở PR hoặc gọi thủ công
- Job `check` cài theo lock, lint, format, unit test và kiểm Compose
- Job `integration` dựng Spark, chạy Kafka/Delta fixture, CDC/Iceberg rồi thử triển khai gói
- Artifact `integration-evidence` giữ log và báo cáo để đối chiếu sau khi runner bị dọn
- Job CI mặc định không tải weights và không backtest Chronos, phần ML chạy tại máy bằng lệnh Giai đoạn 6–7
- App smoke trên CI báo rõ ML có dữ liệu hay chỉ hiện hướng dẫn, không gọi trường hợp này là đã benchmark model trên GitHub
- `.github/workflows/release.yml` tạo gói khi có tag `v*` hoặc được gọi thủ công
- Muốn kiểm bản nào đã qua CI, đối chiếu SHA ở trang Actions với `git rev-parse HEAD`

### 7.6 · Chuẩn bị bảo vệ


- `presentation/` giữ năm slide và nguồn nội dung, gồm bìa trong giới hạn tổng
- `docs/defense-demo.md` giữ kịch bản 6 phút với dữ liệu và stack đã chuẩn bị
- Mở app bằng `uv run streamlit run dashboard/app.py --server.address 127.0.0.1`
- Chỉ chạy service phục vụ bước đang demo, không mở toàn stack trên Mac 8 GB
- Nguồn, checkpoint, log, model weights và `.env` được loại khỏi Git
- `reports/` chỉ giữ số liệu tổng hợp và biên bản kiểm thử để người chấm đối chiếu
- `build.mjs`, `add_chart_sources.py` và `export_pdf.mjs` trong `presentation/` là nguồn dựng slide, cần runtime trình chiếu của Codex
- PPTX có bảng/biểu đồ sửa được và speaker notes, PDF dùng để xem nhanh, không cần dựng lại để chạy pipeline
- RAM/tốc độ trên slide giữ lượt đo ban đầu, lượt chạy lại xem `reports/performance.csv`, WAPE giữ nguyên

### Đọc bằng chứng nghiệm thu

| File | Nội dung |
|---|---|
| `reports/verification.json` | Gold, phát lại, DQ, CDC, Airflow, lựa chọn model và nghiệm thu 6–7 |
| `reports/leaderboard.csv` | MAE, RMSE, WAPE, bias, pinball và coverage |
| `reports/performance.csv` | Thời gian load/inference và peak RAM từng model |
| `reports/horizon_metrics.csv` | Sai số theo ngày dự báo thứ 1–7 |
| `reports/unit-tests.txt` | Kết quả pytest đã chạy |
| `reports/presentation.json` | Kết quả kiểm tra PPTX/PDF |

- File chi tiết của model vẫn ở `artifacts/ml`, log và các lượt nghiệm thu ở `artifacts/logs` và `artifacts/evidence`
- Lượt nghiệm thu 6–7 gần nhất mất 107,97 giây khi đã có Gold history và model cache, 23 test qua, staging đủ 11 trang và HTTP healthy
- Các số đo là kết quả của từng lượt chạy, không phải cam kết thời gian hoặc tổng RAM của cả máy

### Đối chiếu rubric B27/B28/B29

| Phần chính | Điểm | Bằng chứng |
|---|---:|---|
| Medallion | 15 | Kafka/Spark UI, bảng Bronze/Silver/Gold và sơ đồ hai luồng |
| Fact streaming | 20 | Kafka `readStream`, checkpoint, khởi động lại và đối chiếu khóa/tổng trước sau phát lại |
| Silver | 15 | Luật YAML, lỗi thực đo, file control và quarantine |
| Mô hình sao | 15 | Mức chi tiết mỗi dòng, khóa thay thế, Unknown, `dim_date` đóng hai vai |
| DIM batch | 7 | Nạp CSV hai lần, số dòng và khóa giữ nguyên |
| Delta Lake | 10 | `MERGE`, `DESCRIBE HISTORY`, truy vấn phiên bản cũ |
| Airflow | 13 | Hai DAG, thử lại, Graph, cùng ngày chạy lại cho cùng kết quả |
| Tái lập | 5 | Từ repo sạch, lệnh trong README, kiểm tài nguyên và bằng chứng |


- Bằng chứng tổng hợp nằm trong `reports/verification.json`, dữ liệu nguồn và checkpoint không đưa lên Git
- Điểm số do giảng viên đánh giá, project không tự chấm điểm

## Nguồn đối chiếu

- B27 trang 6, 11–13, 23–24, 39–40 · Đề bài, Option D, rubric và checkpoint Workshop 1
- B28 trang 7–17 và 19–20 · Ghi đúng một lần theo khóa nghiệp vụ, mô hình sao, Delta, Airflow, README và bảng điều khiển
- B29 trang 7–12 · Trình diễn, thời lượng và bảng kiểm chấm · Số trang tính theo thứ tự trình chiếu
- README và DATASETS trong `final-project-stack` · Bản rubric rời được nhắc trong slide chưa có trong bộ nguồn đã kiểm tra
- [Spark Structured Streaming 3.5.3](https://archive.apache.org/dist/spark/docs/3.5.3/structured-streaming-programming-guide.html) · [Airflow SparkSubmitOperator](https://airflow.apache.org/docs/apache-airflow-providers-apache-spark/stable/_api/airflow/providers/apache/spark/operators/spark_submit/index.html) · [uv lock và sync](https://docs.astral.sh/uv/concepts/projects/sync/)
- [Debezium PostgreSQL 3.4](https://debezium.io/documentation/reference/3.4/connectors/postgresql.html) · [Iceberg Spark writes](https://iceberg.apache.org/docs/1.7.2/spark-writes/) · [Iceberg snapshots và time travel](https://iceberg.apache.org/docs/1.7.2/spark-queries/) · [GitHub Actions artifacts](https://docs.github.com/en/actions/tutorials/store-and-share-data)
