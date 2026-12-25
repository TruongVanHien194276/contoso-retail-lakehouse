# Kết quả Giai đoạn 0–2

## Môi trường đã kiểm tra

- Mac Apple M3, RAM 8 GB, Docker ARM64 với khoảng 3,8 GiB
- Spark 3.5.3, Java 17, Delta Lake 3.2.1, Iceberg 1.7.2 trong image của lớp
- Spark chạy `local[2]`, bộ nhớ heap của driver 1 GB, từng application chạy lần lượt
- Kafka API qua Redpanda v24.2.7
- `stack_check` đạt `STACK OK`, kiểm Kafka, Structured Streaming, Delta MERGE/time travel và Iceberg MERGE/snapshots
- Airflow 3.3.2 và SparkSubmitOperator đã build và kiểm import, scheduler của đồ án sẽ triển khai ở giai đoạn điều phối

## Nguồn tháng 01/2024

| Chỉ số | Kết quả |
|---|---:|
| Dòng nguồn | 41.583 |
| Khóa OrderKey + LineNumber phân biệt | 41.583 |
| Tổng số lượng sản phẩm | 129.904 |
| Ngày đầu/cuối | 01/01–31/01/2024 |
| Quantity sai | 0 |
| Ngày giao trước ngày đặt | 0 |
| Giá âm | 0 |

- Chi tiết null từng cột, SHA-256 và nguồn ở `artifacts/profile/2024-01.json`
- Phân bố ngày và loại tiền ở `artifacts/profile/daily_counts.csv` và `currency_counts.csv`

## Phát lại

| Chỉ số | Trước phát lại | Sau phát thêm 5.000 |
|---|---:|---:|
| Bản tin Bronze | 41.583 | 46.583 |
| Dòng Silver | 41.583 | 41.583 |
| Khóa Silver phân biệt | 41.583 | 41.583 |
| Tổng số lượng | 129.904 | 129.904 |
| Khóa nguồn bị thiếu | 0 | 0 |
| Khóa thừa ngoài nguồn | 0 | 0 |
| Dòng vi phạm trong Silver | 0 | 0 |

- Tổng `Quantity × NetPrice` giữ nguyên ở 34.734.071,2966 theo tiền gốc
- Đã xác nhận ở Giai đoạn 3 rằng giá cơ sở của nguồn là USD, tổng này không trộn tiền tệ dù khóa báo cáo còn tên `net_local`
- Bằng chứng ở `artifacts/evidence/replay_comparison.json`

## Cài lỗi, seed 42

| Producer | Số lượng |
|---|---:|
| Dòng nguồn được chọn | 5.000 |
| Dòng bị làm bẩn | 52 |
| Bản tin rác thêm vào | 22 |
| Bản tin trùng thêm vào | 94 |
| Bản tin phát lệch thứ tự | 99 |
| Tổng bản tin gửi | 5.116 |
| Lỗi gửi Kafka | 0 |

| Pipeline | Số lượng |
|---|---:|
| Bronze và audit | 5.116 |
| Bản tin quarantine phân biệt | 76 |
| Dòng hợp lệ Silver | 4.948 |
| Khóa hợp lệ phân biệt | 4.948 |
| Vi phạm luật trong Silver | 0 |

- Một bản tin có thể sai nhiều luật, nên tổng số lỗi theo luật có thể lớn hơn số bản tin quarantine
- Chi tiết ở `artifacts/evidence/dq.json` và nhật ký `artifacts/logs/dq_producer.log`

## Dừng và khởi động lại tác vụ live

- Script `scripts/check_live.py` dừng container khi hai truy vấn đang chạy, giữ dữ liệu và hai checkpoint, rồi tiếp tục xử lý
- Kết quả cuối có 10.200 bản tin Bronze và 5.000 dòng Silver phân biệt, không có vi phạm chất lượng
- Nhật ký tổng kết ghi `LIVE RESTART: PASS`
- Bằng chứng ở `artifacts/evidence/live.json`, `artifacts/logs/live_test.log` và `live_resumed.log`
- Spark UI đã phản hồi API application ở cổng 4040, lưu ở `artifacts/evidence/spark_applications.json`

## Phạm vi tiếp theo

- Giai đoạn 3–5 đã có code dimension, Gold, Airflow, CI/CD tại máy và bảng điều khiển
- Kết quả mới ghi trong `docs/results-stages-3-5.md`
- CDC/Iceberg, dự báo và bộ bảo vệ đã hoàn thiện, xem `docs/stages-3b-6-7.md`
