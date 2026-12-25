# Dữ liệu Contoso

Đây là Option dùng cho project · Nguồn SQLBI, bản CSV dựng sẵn một triệu đơn · [Trang tải](https://github.com/sql-bi/Contoso-Data-Generator-V2-Data/releases/tag/ready-to-use-data)

```bash
docker compose run --rm fetch D
```

| File trong data/raw/D | Số dòng | Nội dung |
|---|---:|---|
| `sales.csv` | 2.349.091 | Một dòng hàng, khóa OrderKey + LineNumber |
| `orders.csv`, `orderrows.csv` | 980.666 đơn | Cùng dữ liệu bán hàng, tách phần đầu đơn và dòng hàng |
| `customer.csv` | 104.990 | Khách hàng |
| `product.csv` | 2.517 | Sản phẩm |
| `store.csv` | 74 | Cửa hàng |
| `date.csv` | — | Lịch nguồn |
| `currencyexchange.csv` | — | Tỷ giá theo ngày, năm loại tiền |
| `csv-1m.7z` | — | File nén đã tải |

- Fetch D giải nén cả bộ, không dùng --month
- Dữ liệu từ 05/2016 đến 12/2025, tổng 116 tháng
- Tháng 01/2024 có 41.583 dòng hàng
- Topic `contoso.sales`, key Kafka `OrderKey` để các dòng cùng đơn vào chung partition
- Sắp theo OrderDate, OrderKey, LineNumber, giữ các giá trị CSV dạng chuỗi
- Các phép kiểm tra của lớp trên fact gốc đều có số lỗi bằng 0
- CloseDate và Status trống ở 59 cửa hàng đang mở là hợp lệ
- Dùng --dirty, --duplicates, --late và --garbage để kiểm Silver, đối chiếu số đếm với file control
- Giấy phép MIT · [Giấy phép bộ sinh dữ liệu](https://github.com/sql-bi/Contoso-Data-Generator-V2/blob/main/LICENSE)
- Trên Mac 8 GB, cắt tháng trước khi replay theo hướng dẫn Giai đoạn 1 trong README

```bash
docker compose run --rm producer D --from 2024-01-01 --to 2024-04-01 --dirty 0.005 --duplicates 0.01
```

## Phạm vi project

- Dùng tháng 01/2024 cho core, 01–06/2024 cho lịch sử dự báo
- Grain là một dòng hàng, khóa `OrderKey + LineNumber`, event time là `OrderDate`
- Giá nguồn là USD, `ExchangeRate` quy đổi USD sang tiền địa phương
- Pipeline dùng topic riêng `contoso.sales.core`, `contoso.sales.dq`, `contoso.sales.live` và `contoso.sales.history`
- Chạy tải, cắt tháng và phát dữ liệu theo Giai đoạn 1–2 trong README
- Không đưa dữ liệu, checkpoint hoặc weights lên Git

## Tham số producer

| Tham số | Cách dùng |
|---|---|
| `--from TIME` | Lấy từ mốc này, gồm cả mốc đầu |
| `--to TIME` | Dừng trước mốc này, loại mốc cuối |
| `--limit N` | Tối đa N dòng sau khi lọc thời gian và sắp xếp |
| `--rate R` | Message mỗi giây, mặc định 2.000, 0 là gửi hết tốc độ |
| `--topic NAME` | Đổi topic đích |
| `--partitions N` | Số partition khi tạo topic, mặc định 3 |
| `--duplicates P` | Tỷ lệ dòng gửi thêm một lần |
| `--late P` | Tỷ lệ dòng phát trễ thứ tự |
| `--late-by N` | Khoảng trễ tối đa theo lượt phát |
| `--garbage P` | Tỷ lệ message hỏng thêm vào |
| `--dirty P` | Tỷ lệ dòng bị làm âm số hoặc xóa trường bắt buộc |
| `--seed S` | Giữ kịch bản lỗi lặp lại được |
| `--dry-run` | Chỉ in 20 message đầu, không gửi Kafka |

- Job có thể bắt đầu trước, trong hoặc sau lúc producer phát, Kafka giữ message để đọc
- Khi tạo bài thử mới, chọn topic và namespace riêng để giữ bằng chứng lượt cũ
- Nếu xóa topic thử bằng rpk, cần dùng checkpoint mới vì offset cũ không còn tồn tại
