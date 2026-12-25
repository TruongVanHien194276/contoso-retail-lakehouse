# Hồ sơ dự báo số lượng bán

- Chọn seasonal-naive bằng tập validation, không chọn bằng test
- WAPE validation 11.67%
- WAPE test 10.33%, MAE 60.56 sản phẩm/ngày/nhóm
- Snapshot Gold: `e0c17dda9ff2469bbce97103bcc51342`
- Chuỗi được chọn bằng số lượng 01–04/2024, trước thời gian đánh giá
- Validation: 06/05–02/06, test: 03/06–30/06/2024, mỗi mốc dự báo 7 ngày
- Mỗi mốc chỉ đọc tối đa 112 ngày đã quan sát, dùng CPU 2 thread
- Các model Chronos chạy zero-shot, không fine-tune trên máy 8 GB
- Baseline chỉ có P50, không gán dải dự báo giả cho baseline
- P10–P90 là dải mục tiêu 80%, xem coverage thực đo ở leaderboard
- Dữ liệu mô phỏng, chưa biết tồn kho, không coi số bán là toàn bộ nhu cầu
- Inference đo sau warmup, RAM là peak của một tiến trình mỗi model
- Benchmark sáu tháng chưa đảm bảo độ chính xác khi mùa vụ hoặc hành vi đổi
