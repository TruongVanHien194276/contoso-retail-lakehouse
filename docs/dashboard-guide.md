# Dashboard phân tích Contoso

## Mở app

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

## 11 trang phân tích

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

## Công thức chính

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

## Hai phép thử tương tác

- **Chiết khấu**: kéo số điểm % muốn giảm, app tính phần tiền có thể thu hồi trong giả định
- Mỗi dòng chỉ giảm tối đa mức đang chiết khấu, dòng không giảm giá không tạo phần tiền thu hồi
- Giữ nguyên số lượng và giá vốn, chưa mô hình hóa khách giảm mua khi tăng giá
- **Giao hàng**: kéo ngưỡng 0–10 ngày để xem số đơn, tỷ lệ và doanh thu gắn với đơn vượt ngưỡng
- Ngưỡng này do người xem đặt để phân tích, chưa phải SLA chính thức từ luồng CDC
- Doanh thu gắn với đơn vượt ngưỡng không đồng nghĩa doanh thu bị mất

## Số liệu từ toàn tháng 01/2024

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

## Xuất bảng để đối chiếu

```bash
uv run python scripts/report_business.py --namespace core
cat artifacts/evidence/business_expanded.json
```

- CSV nằm trong `artifacts/business/core/<snapshot_id>/`
- Gồm `daily.csv`, `products_abc.csv`, `customers.csv`, `geography.csv`, `discounts.csv`, `delivery_threshold_3d.csv`
- Báo cáo JSON giữ snapshot nguồn, kỳ dữ liệu, KPI, mức tập trung và kịch bản chiết khấu
- Nút tải CSV của từng trang xuất bảng tổng hợp, nút cuối app xuất các dòng đang lọc

## Code và cấu hình máy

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
