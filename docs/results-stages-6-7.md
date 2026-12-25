# Kết quả Giai đoạn 6–7

- Máy Apple M3 ARM64, RAM 8 GB, Python 3.11.15
- Version nghiệm thu: `stage67-20261225-025116-db5de6`
- Lượt chạy UTC: 25/12/2026, 02:51:16–02:53:04
- Tổng 107,97 giây, đã có Gold history và model cache, không tính backfill/tải weights lần đầu
- Biên bản đầy đủ: `artifacts/evidence/stages67.json`, bản tổng hợp trong `reports/stages-6-7.json`

## Phần đã chạy thật

| Bước | Kết quả | Giây |
|---|---|---:|
| Dừng service nặng của Contoso | Đạt, không dừng service project khác | 0,51 |
| Kiểm ba model trong cache offline | Đúng revision | 0,29 |
| Chạy lại bốn model | Mỗi model một tiến trình, CPU 2 thread | 20,36 |
| Dự báo bằng model đã chọn | 35 dòng, 01–07/07/2024 | 0,51 |
| Kiểm ML với Gold | Đủ lịch, đúng actual, metric tính lại khớp | 0,67 |
| Ruff + kiểm format | Không lỗi | 0,21 |
| Pytest | 23 passed | 8,10 |
| Diễn tập phát lại | Bronze tăng 100, Silver và tổng tiền giữ nguyên | 59,81 |
| Đóng gói | Có archive và SHA-256 | 0,18 |
| Triển khai gói | Giải nén rồi chạy lại test bằng mã trong gói | 9,30 |
| AppTest bản staging | Đủ 11 trang, có dữ liệu CDC và ML | 6,52 |
| HTTP staging | Health trả `ok`, server tự dừng sau khi kiểm | Đạt |

- Thời gian là một lượt đo trên máy này, không phải cam kết thời gian mọi lần chạy
- Các bước có overhead và kiểm HTTP nên tổng không bằng cộng các hàng đã làm tròn

## Đối soát Giai đoạn 6

- Gold history có 201.510 dòng, snapshot `e0c17dda9ff2469bbce97103bcc51342`
- Chuỗi có 910 dòng, gồm 5 nhóm × 182 ngày
- Backtest có 1.120 dòng, đủ model/nhóm/cutoff/ngày và đúng split
- Forecast của bốn model có 140 dòng, bản sử dụng có 35 dòng
- Actual khớp lượng bán lấy lại từ fact Gold, revision khớp cấu hình pin
- Không có P50 âm, NaN hoặc inf, phân vị của Chronos đúng thứ tự
- Leaderboard và metric theo horizon được tính lại từ dự báo chi tiết
- Cấu hình được lưu cùng dataset, chặn đổi lịch giữa các bước
- Chặn cutoff sớm hơn dữ liệu dùng để chọn model và chặn cấu hình vượt giới hạn cho máy 8 GB

| Model | WAPE validation | WAPE test | Peak process MiB | Inference median giây |
|---|---:|---:|---:|---:|
| Seasonal Naive | 11,67% | 10,33% | 121,98 | 0,00128 |
| Chronos-2 Small | 19,31% | 9,74% | 495,33 | 0,05222 |
| Chronos-3 Mini | 12,19% | 9,05% | 597,02 | 0,16246 |
| Chronos-3 Tiny | 12,69% | 9,34% | 511,73 | 0,09217 |

- Inference tính cho 5 chuỗi × 7 ngày sau warmup, không gồm load model
- Seasonal Naive tiếp tục được chọn từ validation/RAM, không dùng test để đổi lựa chọn
- Chronos-3 Mini có WAPE test thấp nhất, ba model Chronos đều có dải P10–P90 thực
- Forecast tuần 01–07/07 chưa có actual, không có điểm accuracy cho tuần tương lai này

## Đối soát Giai đoạn 7

- Phát lại 100 bản tin bằng Kafka và Spark thật, giữ checkpoint
- Bronze tăng 46.683 → 46.783, Silver giữ 41.583 khóa
- Số lượng giữ 129.904, doanh thu cơ sở USD giữ 34.734.071,2966
- Silver có 0 vi phạm, không có khóa nguồn thiếu/thừa
- Gói SHA-256: `46c54c01b62b22cb6d004e7d45cc26af1d5802f5b490cde80cc851f7795ca227`
- App staging đọc đủ 41.583 dòng, mở 11 trang bằng AppTest
- Hai trang CDC/ML có dữ liệu thật, không chỉ hiển thị thông báo chưa có dữ liệu
- Đã khởi động server staging trên cổng local riêng, HTTP healthy rồi dừng đúng tiến trình được tạo
- Dữ liệu, weights, checkpoint và `.env` không nằm trong archive
- Năm slide bảo vệ và kịch bản 6 phút hiện có được giữ trong project

## Chạy lại

```bash
uv run --group ml python scripts/validate_stages67.py \
  --offline-models --demo \
  > artifacts/logs/stages67.log 2>&1

cat artifacts/evidence/stages67.json
```

- Mỗi lượt tạo version và thư mục log mới
- Nếu có lỗi, đọc bước `passed: false` và file log tương ứng, không xóa checkpoint để làm xanh báo cáo
