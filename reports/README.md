# Kết quả nghiệm thu

- Máy kiểm thử: Apple M3, RAM 8 GB, Docker khoảng 3,8 GiB
- Số liệu bên dưới lấy từ các lượt chạy thực tế, không phải mục tiêu dự kiến
- Bằng chứng máy đọc được nằm trong `verification.json`
- Log và dữ liệu chi tiết giữ ở `artifacts/` tại máy

| Phần | Kết quả |
|---|---|
| Nguồn | Contoso SQLBI, tháng 01/2024 làm phần lõi, 01–06/2024 cho dự báo |
| Streaming | Kafka → Delta Bronze → Silver, có checkpoint và phát lại |
| Silver | 41.583 dòng, 41.583 khóa, không vi phạm sau xử lý |
| Cài lỗi | 5.116 bản tin, 76 quarantine, 4.948 dòng Silver, 0 vi phạm |
| Gold | 41.583 dòng, 129.904 sản phẩm, doanh thu 34.734.071,2966 USD |
| Star schema | Fact gọn, 5 khóa ngoại, ngày đặt/giao dùng hai vai trò, join giữ nguyên số dòng |
| Dimension | 2.518 sản phẩm, 75 cửa hàng, 104.991 khách, 1.462 ngày, đã gồm Unknown |
| Delta | MERGE chống trùng, lịch sử phiên bản, đọc lại version 0 được 41.583 dòng |
| CDC/Iceberg | Snapshot, insert/update/delete, schema evolution, time travel, reapply không đổi |
| Airflow | Streaming, batch, CDC và stack_check đều thành công, batch chạy lại cùng kỳ giữ kết quả |
| Dashboard | 11 trang, bảng/CSV, nhiều dạng biểu đồ và công thức business |
| Lịch sử | 201.510 dòng, 182 ngày, doanh thu 169.098.858,7086 USD |
| Dự báo | 5 nhóm hàng, 4 mô hình, 4 cutoff validation + 4 cutoff test, horizon 7 ngày |
| Test | 23 bài qua tại máy, chi tiết `unit-tests.txt` |
| CI tích hợp tại máy | 553 bản tin → 500 Silver/Gold, 3 quarantine, doanh thu 29.500 USD |
| Triển khai thử | Giải nén gói đã kiểm SHA-256, mở 11 trang từ mã trong gói, CDC/ML có dữ liệu |
| Demo | Phát lại 100 bản tin mất 73,26 giây, Bronze tăng 100, Silver và tổng tiền giữ nguyên |
| Bảo vệ | 5 slide gồm cả bìa, kịch bản demo 6 phút, PPTX và PDF trong `presentation/` |

- `leaderboard.csv`: MAE, RMSE, WAPE, bias, pinball loss, coverage và độ rộng dải dự báo
- `performance.csv`: RAM và thời gian inference sau warmup trên CPU
- `horizon_metrics.csv`: lỗi theo ngày dự báo
- `selected_model.json`: model được chọn bằng validation, không dùng test để chọn
- `model_card.md`: kỳ đánh giá, phạm vi sử dụng và giới hạn dữ liệu
- `stages-6-7.json`: lượt chạy lại bốn model, đối soát Gold, diễn tập và kiểm gói staging
- CI trên GitHub xem mục Actions của repo, không coi kiểm thử tại máy là kết quả của GitHub
- CI trả quyền thư mục fixture về UID/GID của runner sau khi Spark ghi, để bước triển khai chạy được trên Linux
- Không đưa raw CSV, dữ liệu khách hàng, checkpoint hoặc trọng số mô hình vào đây
