# Hoàn thiện CDC, dự báo và bộ bảo vệ

- Hướng dẫn Giai đoạn 6–7 đầy đủ, gồm cách kiểm file, lỗi thường gặp và lệnh nghiệm thu nằm trong [README](../README.md#giai-đoạn-6--dự-báo-sáu-tháng-trên-cpu)
- Kết quả chạy lại hai giai đoạn nằm trong [biên bản](results-stages-6-7.md)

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

## Giai đoạn 6 · Dự báo sáu tháng trên CPU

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

### 6.2 · Cài nhóm ML và tải model

```bash
uv sync --locked --group ml
uv run --group ml python ml/fetch_models.py
uv run --group ml python ml/prepare.py --namespace history
```

- Model, revision và license ghi trong `config/models.json`, không dùng `main` thay cho revision cố định
- Cache trọng số ở `artifacts/models`, không đưa lên Git
- `config/forecast.yml` giữ horizon, cửa sổ quá khứ, cutoff và giới hạn CPU
- Chọn 5 nhóm theo số lượng 01–04, trước các mốc đánh giá
- Bộ chuỗi có 910 dòng: 5 nhóm × 182 ngày, chỉ điền 0 sau khi kiểm đủ ngày trong fact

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

- Chạy tuần tự Seasonal Naive(7), Chronos-2 Small, Chronos-3 Mini, Chronos-3 Tiny
- Mỗi model có một tiến trình riêng, PyTorch CPU 2 thread, batch size 2
- Mỗi cutoff đọc tối đa 112 ngày đã quan sát, dự báo 7 ngày
- Validation gồm 4 tuần từ 06/05–02/06, test 4 tuần từ 03/06–30/06/2024
- Không đưa ngày giao, doanh thu tương lai hoặc giá trị sau cutoff vào context
- Giữ nguyên tiêu chí chọn: trong 1 điểm % WAPE tốt nhất trên validation, ưu tiên RAM thấp rồi thời gian inference
- Không đổi tiêu chí sau khi thấy kết quả test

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

### File kết quả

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

## Giai đoạn 7 · CI/CD và bảo vệ

### Kiểm thử và triển khai gói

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

### Chuẩn bị bảo vệ

- `presentation/` giữ năm slide và nguồn nội dung, gồm bìa trong giới hạn tổng
- `docs/defense-demo.md` giữ kịch bản 6 phút với dữ liệu và stack đã chuẩn bị
- Mở app bằng `uv run streamlit run dashboard/app.py --server.address 127.0.0.1`
- Chỉ chạy service phục vụ bước đang demo, không mở toàn stack trên Mac 8 GB
- Nguồn, checkpoint, log, model weights và `.env` được loại khỏi Git
- `reports/` chỉ giữ số liệu tổng hợp và biên bản kiểm thử để người chấm đối chiếu
