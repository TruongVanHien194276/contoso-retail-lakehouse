# Kịch bản bảo vệ

## Chuẩn bị trước giờ trình bày

- Hoàn thành toàn bộ validation và mở app trước, kiểm `http://127.0.0.1:8501/_stcore/health`
- Có sẵn bằng chứng trong `reports/`, các lượt Airflow xanh và kết quả model
- Dùng tổng cộng 5 slide trong `presentation/`, gồm cả bìa
- Phần trình bày 15 phút: bài toán 2 phút, thiết kế 3 phút, demo 6 phút, hỏi đáp 4 phút
- Không dành 6 phút demo để build image, tải nguồn hoặc chạy lại cả backfill
- Một lượt batch đủ bốn ứng dụng trên máy đã mất khoảng 8–10 phút, chuẩn bị trước hai lượt cùng ngày
- Chỉ bật service của phần đang demo trên M3 8 GB
- Sau khi Spark demo kết thúc, chỉ mở `airflow-apiserver` để xem Graph đã lưu, giữ scheduler/worker tắt

## Demo 6 phút với dữ liệu đã chuẩn bị

| Thời gian | Thao tác | Điều cần chứng minh |
|---|---|---|
| 0:00–0:40 | Mở báo cáo nguồn và bảng model sao | Grain dòng hàng, khóa, hai vai trò ngày |
| 0:40–2:10 | Phát lại 100 dòng vào topic core rồi chạy Spark tiếp checkpoint | Kafka thật, readStream, Bronze/Silver, không nhân đôi |
| 2:10–2:50 | Đọc `core.json` và `dq.json` | 41.583 khóa, lỗi trong Silver 0, quarantine theo luật |
| 2:50–3:40 | Mở Airflow Graph và hai lượt batch cùng ngày đã success | Phụ thuộc, retry, pool một slot và idempotency |
| 3:40–4:30 | Mở trang Vận hành CDC | r/c/u/d, dòng xóa, snapshot cũ và cột mới |
| 4:30–5:20 | Mở trang Sản phẩm hoặc Chiết khấu | Pareto/ABC, mẫu số đúng, insight có số |
| 5:20–6:00 | Mở Dự báo & mô hình | So bốn model, validation/test, RAM và dải quantile |

### Phát lại để demo streaming thật

```bash
# Khi demo trực tiếp, dừng các service Airflow trước để nhả RAM
docker compose -f docker-compose.yml -f compose.mac.yml stop \
  airflow-scheduler airflow-dag-processor airflow-apiserver spark-worker spark-master
docker compose up -d --wait redpanda

uv run python scripts/replay.py D --topic contoso.sales.core --limit 100
bash scripts/spark.sh /app/jobs/pipeline.py \
  --namespace core --topic contoso.sales.core --mode once
bash scripts/spark.sh /app/jobs/verify_stage2.py \
  --namespace core --expected 41583
```

- Giữ nguyên checkpoint, kết quả phải vẫn có 41.583 dòng Silver và 129.904 sản phẩm
- Bronze tăng theo số message đã gửi, Silver chống trùng theo khóa nghiệp vụ
- Không xóa checkpoint để làm xanh một lỗi demo
- Mở tab Spark UI 4040 trong lúc job chạy, tab Structured Streaming là bằng chứng luồng đang xử lý
- Bài dừng/khởi động lại ở Giai đoạn 2 trong README, bằng chứng trong `reports/verification.json` mục `live`

```bash
# Xem các lượt chạy đã lưu, không khởi động thêm Spark job
docker compose -f docker-compose.yml -f compose.mac.yml up -d airflow-apiserver
```

- Đợi API healthy rồi mở `http://127.0.0.1:8085`
- Khi demo kết thúc, dừng `airflow-apiserver` và Redpanda nếu chỉ cần xem dashboard

## Các câu cần giải thích được

- Checkpoint giữ offset đã đọc, MERGE chống bản tin phát lại theo khóa
- Bronze giữ message gốc, Silver giữ dòng hợp lệ và audit, Gold chuẩn hóa số đo
- Fact chuẩn dùng surrogate key, bản rộng cho app là lớp đọc nhanh
- `dim_date` sinh bằng code, nối hai lần cho ngày đặt và ngày giao
- Giá nguồn là USD, ExchangeRate là USD sang tiền địa phương
- Giữ tombstone nghiệp vụ trong Iceberg để sự kiện cũ không làm sống lại policy
- Spark foreachBatch có session riêng, đọc lại Iceberg cần metadata mới
- Dừng Connect và PostgreSQL nguồn sau khi Kafka đã giữ đủ thay đổi giúp máy 8 GB chạy được Spark
- Không lấy test để chọn model, không gọi WAPE là accuracy
- Chronos-3 Mini tốt nhất trên test, baseline vẫn thắng lựa chọn theo validation và RAM đã chốt
- P10–P90 là dải mục tiêu 80%, coverage thực tế phải đo lại
- Dữ liệu Contoso mô phỏng, chưa biết hết tồn kho và chi phí vận hành

## Nếu demo gặp lỗi

- Mở đúng log của ứng dụng đang lỗi, giữ dữ liệu/checkpoint để kiểm tra
- Dùng biên bản đã lưu để giải thích bước đã chạy, nói rõ phần nào chưa chạy lại trực tiếp
- Không thay số đo thật bằng giá trị viết tay để khớp slide
- Người chấm có thể chạy lại từ README và xem CI của đúng commit trên GitHub
