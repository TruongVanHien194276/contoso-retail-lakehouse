# Kết quả Giai đoạn 3–5

## Máy và cách chạy

- Mac Apple M3, RAM 8 GB, Docker ARM64 khoảng 3,8 GiB
- Spark 3.5.3, Delta 3.2.1, Airflow 3.3.2
- Chạy trực tiếp dùng `local[2]`, driver 1 GB
- Chạy qua Airflow dùng Spark standalone, driver 768 MB, executor 512 MB, 1 core
- Pool `spark_one_job` có một slot, các task Spark chạy lần lượt
- Bản đo lúc đang chạy giữ tại `artifacts/evidence/resources_airflow_active.txt`, không coi đây là RAM cực đại của cả lượt

## Gold tháng 01/2024

| Chỉ số | Kết quả |
|---|---:|
| Dòng fact | 41.583 |
| Số lượng bán | 129.904 |
| Doanh thu USD | 34.734.071,2966 |
| Lãi gộp USD | 19.416.312,6966 |
| Biên lãi gộp | 55,90% |
| FK sản phẩm/cửa hàng/khách hàng Unknown | 0 |
| Sai số vòng quy đổi lớn nhất | 0,000001 USD |
| `dim_product`, gồm Unknown | 2.518 |
| `dim_store`, gồm Unknown | 75 |
| `dim_customer`, gồm Unknown | 104.991 |
| `dim_date`, gồm Unknown | 1.462 |

- Đối soát khóa nguồn và đích hai chiều, không có khóa thiếu hoặc thừa
- Tổng doanh thu hai bảng KPI cửa hàng và nhóm hàng khớp fact
- Delta `MERGE` dùng cho Silver và dimension, time travel đọc lại fact version 0
- Mã ứng dụng, version và số dòng từng dimension nằm trong `artifacts/evidence/gold_core.json`
- Thư mục xuất có UUID riêng, manifest chỉ đổi sau khi các bảng Parquet đã ghi xong
- SCD Type 1 cập nhật dimension hiện hành, chưa phải SCD Type 2

## Sửa cách hiểu tiền tệ

- Đối chiếu generator SQLBI và dữ liệu sản phẩm cho thấy giá nguồn là USD, tỷ giá là USD → tiền địa phương
- Không chia trực tiếp `Quantity × NetPrice` cho tỷ giá để tính USD
- Đã sửa README và tài liệu Giai đoạn 0–2, giữ tên khóa `net_local` để báo cáo phát lại cũ vẫn đọc được
- Lãi gộp chỉ lấy doanh thu trừ giá vốn sản phẩm, chưa trừ chi phí vận hành

## Airflow và nạp lại

- Script nghiệm thu: `scripts/validate_airflow.py`
- Streaming đọc lại checkpoint, batch chạy hai lần cùng ngày `2024-01-02`
- Lượt batch đầu hoàn tất trong 571,3 giây, số dòng và chỉ số giữ nguyên
- Log đã có `HAI DAG VÀ NẠP LẠI: ĐẠT`, số dòng, số lượng, doanh thu, lãi và dimension không đổi
- Kết quả từng lượt và thời gian được ghi tại `artifacts/evidence/airflow_runs.json`
- Log đầy đủ tại `artifacts/logs/airflow_validation.log` và `logs/dag_id=.../`

| DAG | Mã lượt chạy | Trạng thái | Giây |
|---|---|---|---:|
| Streaming | `verify-da927cff7905` | success | 161,5 |
| Batch lần 1 | `verify-bb4c1bc03ac9` | success | 571,3 |
| Batch lần 2 | `verify-0a9eb91751eb` | success | 487,4 |

- Fact hiện ở Delta version 2, đọc lại version 0 vẫn có 41.583 dòng
- Đã kiểm khóa thay thế của cả bốn dimension không trùng, hai khóa ngày tham chiếu được `dim_date`
- Spark master ghi nhận 10 ứng dụng `FINISHED`, bản JSON nằm ở `artifacts/evidence/spark_cluster.json`
- Đã dừng Spark và các service Airflow sau nghiệm thu để dành RAM cho app

## Dashboard và nhận định

- App có 11 trang, gồm thêm Vận hành CDC và Dự báo & mô hình
- Có lọc khoảng ngày, kênh bán, tải CSV, biểu đồ tương tác và nhận định theo bộ lọc
- Health endpoint đã trả `ok`, trang thật hiển thị đủ KPI và biểu đồ
- DuckDB đọc Parquet, Streamlit giữ cache theo đường dẫn snapshot

| Nhận định tháng 01/2024 | Số liệu | Việc cần xem xét |
|---|---|---|
| Online đóng góp phần lớn doanh thu | 21,30 triệu USD, chiếm 61,32% | Ưu tiên theo dõi nhu cầu và vận hành kênh Online |
| Games and Toys có biên lãi thấp nhất | 52,68%, thấp hơn mức chung 55,90% | Kiểm chiết khấu và giá vốn trước khi đẩy tăng số lượng |
| Đuôi giao hàng tập trung ở Online | P50 3 ngày, P90 5 ngày trên 25.299 dòng | Theo dõi nhóm giao lâu, phân tích tiếp theo cửa hàng và ngày |

- Kênh Store có thời gian ghi nhận 0 ngày, không kết luận vận tải của Store nhanh hơn Online từ số này
- Phân vị tính theo dòng hàng, đơn nhiều dòng có trọng số lớn hơn đơn một dòng
- Dữ liệu mô phỏng hỗ trợ trình bày cách phân tích, không đại diện kết quả kinh doanh thật
- Số liệu đầy đủ tại `artifacts/evidence/business_insights.json`

- Có thêm treemap, Pareto, ABC/donut, heatmap lịch, stacked area, Lorenz, box plot, violin và waterfall
- Tách số đơn khỏi số dòng khi tính AOV, phân rã biến động thành phần số đơn và AOV
- Thử ngưỡng giao hàng theo đơn và kịch bản giảm chiết khấu có chặn mức giảm từng dòng
- Bảng chi tiết, công thức và nhận định có trong từng trang, tải được CSV
- Có 17.354 đơn, 15.246 khách, AOV 2.001,50 USD
- Top khoảng 10% khách tạo 40,59% doanh thu, 622 sản phẩm tạo ít nhất 80% doanh thu
- Tổng chiết khấu 2.190.038,2174 USD, bằng 5,93% giá trị niêm yết
- Giảm chiết khấu 1 điểm % trong giả định giữ số lượng/giá vốn có thể thêm 226.085,43 USD lãi gộp, chưa tính phản ứng nhu cầu
- Chi tiết cách đọc và giới hạn ở `docs/dashboard-guide.md`, CSV xuất bằng `scripts/report_business.py`

## Kiểm code và CI/CD

- Đã giãn thêm 165 dòng trống trong 20 file Python, kiểm AST xác nhận phần định dạng không đổi logic
- Ruff giữ dòng tối đa 79 ký tự, thụt lề 4 dấu cách
- `ruff check`, `ruff format --check` và cấu hình Compose đã đạt
- Pytest có 17 bài: công thức business, chống sai số float tạo chiết khấu giả, đối soát export và AppTest 11 trang
- Đã kiểm bộ lọc một ngày/kênh Online, bỏ hết kênh và trường hợp mẫu số bằng 0
- Unit CI không cần dataset, kiểm tích hợp chạy tại máy với Gold thật
- Remote đã cấu hình, workflow kiểm unit, pipeline tích hợp và triển khai gói trên GitHub Actions
- Gói phát hành và SHA-256 nằm ở `artifacts/releases/<version>`
- Kiểm triển khai local đọc Gold chung, không dựng hạ tầng staging riêng
- Đã đóng gói `stage35-v1`, kiểm SHA-256 và triển khai vào `artifacts/staging/stage35-v1`
- Cả 12 bài kiểm thử từ mã đã giải nén đều đạt, log tại `artifacts/staging/stage35-v1/smoke.log`
- `artifacts/evidence/deploy_manifest.json` ghi `status=passed`, dùng chung snapshot Gold để đọc

## Đối chiếu yêu cầu trung tâm

| Yêu cầu trong slide | Code / bằng chứng |
|---|---|
| B27: Option D, khảo sát nguồn, ít nhất 4 luật, có số lỗi | Notebook, profile, 6 luật trong YAML, `dq.json` |
| B27/B28: Kafka streaming, checkpoint, dừng và phát lại không nhân đôi | `pipeline.py`, `live.json`, `replay_comparison.json` |
| B28: dimension nạp batch, chạy hai lần không đổi số dòng | `batch.py`, kết quả hai lượt DAG batch |
| B28: grain, surrogate key, role-playing date, Unknown | Sơ đồ README, `dim_date`, hai khóa ngày trong fact |
| B28: ít nhất hai tính năng Delta/Iceberg | Delta MERGE và time travel có kiểm thực tế |
| B28: DAG batch/streaming tách, phụ thuộc, retry | Hai DAG, pool một slot, mã lượt chạy Airflow |
| B28/B29: Gold metrics và dashboard | 3 bảng KPI, 11 trang Streamlit, số liệu business |
| B29: README tái lập, demo bằng terminal/UI | Lệnh theo bước trong README, log và báo cáo nghiệm thu |

- Slide cho phép Delta **hoặc** Iceberg với ít nhất hai tính năng, luồng chính hiện dùng Delta
- Debezium và Iceberg đã hoàn thành ở Giai đoạn 3B, thêm DAG CDC và trang vận hành
- Phần CDC, dự báo, 5 slide và bộ demo đã bổ sung, xem `docs/stages-3b-6-7.md`
- Repo đích do người dùng cung cấp ở chế độ public, không tự thay đổi quyền chia sẻ hay mời người khác
- Chưa tự chấm điểm hay cam kết đạt điểm cụ thể từ các bằng chứng kỹ thuật
