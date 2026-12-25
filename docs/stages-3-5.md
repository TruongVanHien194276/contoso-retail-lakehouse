# Thực hành Giai đoạn 3–5

- Chạy lệnh từ `~/Documents/Coder/contoso-retail-lakehouse`
- Dùng dữ liệu tháng 01/2024 đã hoàn thành Giai đoạn 2, namespace `core`
- `data/` giữ bảng và checkpoint, `artifacts/` giữ kết quả kiểm tra, `logs/` giữ log Airflow
- Code Python thụt lề 4 dấu cách, tối đa 79 ký tự, cách một dòng giữa các nhóm xử lý
- Comment giải thích chỗ cần lưu ý, giữ nguyên tên API và keyword của công nghệ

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
- Fact join dimension bằng surrogate key, các mã nguồn và thuộc tính giữ thêm phục vụ đối soát và xuất bản đọc cho app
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
| `fact_sales_line` | Đơn × dòng hàng | Khóa, ngày, số lượng, tiền USD/địa phương, thời gian giao |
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
- Hai DAG trên xử lý bán hàng, thêm DAG `contoso_cdc` cho luồng Iceberg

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
- CI tự dựng Spark và kiểm hai luồng Kafka/Delta, Debezium/Iceberg cùng triển khai gói app
- `.github/workflows/release.yml` kiểm mã và đóng gói khi có tag `v*` hoặc nhập version thủ công
- Gói chứa code, DAG, cấu hình, Dockerfile, tài liệu và `uv.lock`, kèm manifest SHA-256
- Không đóng gói `.env`, dataset, checkpoint hay log
- Remote đã cấu hình cho repo project, kết quả CI hiển thị theo commit trên GitHub Actions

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
- Các trang bán hàng theo ngày đặt và kênh, phần chất lượng dùng toàn snapshot
- CDC dùng chính sách hiện hành, dự báo dùng Gold history sáu tháng, hai trang này có phạm vi riêng
- Ô tiền lớn dùng `M` là triệu USD, dấu hỏi cho biết giá trị đầy đủ

### 11 trang phân tích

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
| Vận hành CDC | SLA hiện hành, bar r/c/u/d, timeline, snapshot | Nguồn và Iceberg đã đồng bộ, cập nhật/xóa đã tới đích chưa |
| Dự báo & mô hình | WAPE/MAE/RMSE, thời gian/RAM, heatmap horizon, P10/P50/P90 | Model nào phù hợp CPU và sai số ở đâu |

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

- Có 23 bài kiểm thử, gồm công thức, lịch dự báo và AppTest cho 11 trang
- Kiểm thêm bộ lọc một ngày/kênh Online, bỏ hết kênh và các phép chia mẫu số 0
- Health trả `ok` khi server đang mở

- Phần CDC và mô hình: [hướng dẫn đầy đủ](stages-3b-6-7.md)
