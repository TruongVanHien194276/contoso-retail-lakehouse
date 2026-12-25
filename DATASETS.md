# Dữ liệu và cách tải từng bộ

Bộ lớp có sáu lựa chọn A–F, tải từ nguồn bằng `tools/fetch.py`
File được lưu tại `data/raw/<option>/`, sau đó `tools/replay.py` phát fact vào Kafka

```bash
docker compose --profile tools build
docker compose run --rm fetch D
docker compose run --rm fetch D --list
docker compose run --rm producer D --from 2024-01-01 --to 2024-02-01
```

- File đã tải được dùng lại khi chạy cùng lệnh
- Số dòng và dung lượng dưới đây lấy từ tài liệu lớp, đo ngày 23–24/12/2026
- A/B/C dùng tháng 07/2024, F dùng tháng 10/2019, các kỳ khác cần đo lại
- Ghi nguồn, ngày tải và giấy phép vào README
- Loại thư mục dữ liệu khỏi Git

| Mã | Bộ dữ liệu | Một dòng fact | Cách tải | Dung lượng | Tài khoản |
|---|---|---|---|---|---|
| A | NYC Yellow Taxi | Một chuyến taxi | Một Parquet mỗi tháng | 52 MB/tháng | Không cần |
| B | Chicago Taxi | Một chuyến taxi | API chia trang 100.000 dòng | 245 MB/tháng | Không cần |
| C | BTS Flights | Một chuyến bay | Một ZIP mỗi tháng | 322 MB gồm ZIP và CSV | Không cần |
| D | Contoso V2 | Một dòng hàng trong đơn | Một bộ CSV nén 7z | 49 MB nén, 363 MB giải nén | Không cần |
| E | dunnhumby | Một sản phẩm trong giỏ | File R chuyển thành Parquet | 32 MB | Không cần với bản gói R |
| F | REES46 | Một hành động người dùng | ZIP gồm năm tháng | 451 MB ZIP, tháng đầu 483 MB | Tải được không cần tài khoản khi lớp kiểm tra |

## A · NYC TLC Yellow Taxi

Nguồn là NYC Taxi & Limousine Commission · [Trang dữ liệu](https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page)

```bash
docker compose run --rm fetch A --month 2024-07
docker compose run --rm fetch A --month 2024-07 --month 2024-08
```

| File trong data/raw/A | Số dòng | Nội dung |
|---|---:|---|
| `yellow_tripdata_2024-07.parquet` | 3.076.903 | Fact chuyến taxi |
| `taxi_zone_lookup.csv` | 265 | Mã zone, quận, tên và khu vực dịch vụ |
| `vendor.csv` | 4 | Bảng mã hãng thiết bị |
| `rate_code.csv` | 7 | Bảng mã loại cước |
| `payment_type.csv` | 7 | Bảng mã thanh toán |

- Ba bảng mã nhỏ được fetch.py tạo theo tài liệu TLC bản 05/11/2026 · [Tài liệu cột nguồn](https://www.nyc.gov/assets/tlc/downloads/pdf/data_dictionary_trip_records_yellow.pdf)
- Topic `nyc.yellow_trips`, key `PULocationID`, sắp theo `tpep_pickup_datetime`
- Parquet giữ kiểu số, thời gian đổi sang chuỗi ISO theo giờ địa phương New York
- File tháng 07 có vài chuyến năm 2009 và ngày 01/08, nên lọc kỳ hoặc giữ để kiểm luật Silver
- Tháng 07/2024 có 278.989 dòng thiếu passenger_count, cùng nhóm payment_type = 0
- Có 48.045 dòng trip_distance ≤ 0, 50.379 dòng total_amount < 0, RatecodeID = 99 và giờ đón ngoài tháng
- Fact không có khóa chuyến tự nhiên, có một dòng trùng toàn bộ nội dung
- Cột `Airport_fee` viết hoa chữ A
- Từ 01/2025 có thêm `cbd_congestion_fee`, các dòng 2024 được điền null khi ghép file
- Máy thử của lớp phát cả tháng trong 178 giây với --rate 0
- NYC Open Data công bố dữ liệu được phép sử dụng theo điều khoản của thành phố · [Điều khoản nguồn](https://www.nyc.gov/opendata/get-started/FAQs)

```bash
docker compose run --rm producer A --from 2024-07-01 --to 2024-07-08
```

## B · Chicago Taxi Trips từ 2024

Nguồn City of Chicago, mã bộ taxi `ajtu-isnz`, bảng 77 khu vực `igwz-8jzy` · [Trang dữ liệu](https://data.cityofchicago.org/Transportation/Taxi-Trips-2024-/ajtu-isnz)

```bash
docker compose run --rm fetch B --month 2024-07
```

| File trong data/raw/B | Số dòng | Nội dung |
|---|---:|---|
| `taxi_trips_2024-07_p00.csv` đến `_p05.csv` | 546.279 | Sáu trang dữ liệu chuyến đi |
| `community_areas.csv` | 77 | Mã area_numbe và tên community |

- API Socrata trả tối đa 100.000 dòng mỗi trang, sắp theo trip_id, một tháng mất khoảng 5–15 phút trên máy lớp
- Nếu tải lỗi, chạy lại cùng lệnh để dùng lại trang đã xong
- Topic `chicago.taxi_trips`, key `trip_id`, sắp theo `trip_start_timestamp`
- Giá trị CSV giữ dạng chuỗi, Bronze/Silver chịu trách nhiệm ép kiểu
- Tháng 07/2024 có 60.000 dòng thiếu quãng đường hoặc quãng đường ≤ 0
- Có 54.198 dòng thiếu khu vực trả, 15.668 dòng thiếu khu vực đón
- Giờ được làm tròn 15 phút, một số mã census tract bị ẩn vì quyền riêng tư
- Hãng taxi và loại thanh toán nằm trong fact, dựng dimension bằng job batch
- Điều khoản nguồn ghi dữ liệu cung cấp nguyên trạng, thành phố có thể yêu cầu dừng sử dụng · [Điều khoản Chicago](https://www.chicago.gov/city/en/narr/foia/data_disclaimer.html)

## C · BTS Airline On-Time Performance

Nguồn US Bureau of Transportation Statistics · [Trang tải BTS](https://www.transtats.bts.gov/DL_SelectFields.aspx?gnoyr_VQ=FGJ)

```bash
docker compose run --rm fetch C --month 2024-07
```

| File trong data/raw/C | Số dòng | Nội dung |
|---|---:|---|
| `On_Time_Reporting_Carrier_On_Time_Performance_(1987_present)_2024_7.csv` | 634.613 | Fact chuyến bay |
| `ontime_2024_7.zip` | — | ZIP gốc |
| `bts_readme.html` | — | Mô tả 110 cột nguồn |
| `L_AIRPORT.csv` | 6.947 | Mã và tên sân bay |
| `L_UNIQUE_CARRIERS.csv` | 1.781 | Mã và tên hãng |
| `L_CANCELLATION.csv` | 4 | Lý do hủy chuyến |

- Fetch đổi bảng tra Latin-1 sang UTF-8, tháng 07/2024 cần đổi L_AIRPORT.csv do tên có dấu
- Topic `bts.flights`, key `FlightDate|Reporting_Airline|Flight_Number_Reporting_Airline|Origin`
- Sắp theo FlightDate và CRSDepTime, giữ CSV dạng chuỗi
- Các giờ dạng hhmm là giờ địa phương của sân bay, chưa quy về UTC
- Có 18.372 chuyến hủy, 2.303 chuyến chuyển hướng và 20.675 ArrDelay trống do hai trạng thái này
- ArrDelay trống trong nhóm trên là hợp lệ, cần giữ trạng thái nghiệp vụ
- DepTime = 2400 có 108 dòng, là nửa đêm
- Có 38.668 dòng ArrTime < DepTime, cần xét chuyến qua ngày và múi giờ
- Tail_Number trống ở 3.658 dòng
- Chọn các cột cần cho Silver từ CSV 110 cột, giữ nguyên bản gốc ở Bronze
- Máy lớp phát cả tháng trong 152 giây với --rate 0
- data.gov dẫn đến điều khoản dữ liệu công trình của Chính phủ Mỹ · [Thông tin giấy phép](https://catalog.data.gov/dataset/bts-flight-data)

## D · Contoso Data Generator V2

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

## E · dunnhumby The Complete Journey

Nguồn trong bộ lớp là gói R completejourney, một năm dữ liệu 2017 · [Kho gói R](https://github.com/bradleyboehmke/completejourney)

```bash
docker compose run --rm fetch E
```

| File trong data/raw/E | Số dòng | Nội dung |
|---|---:|---|
| `transactions.parquet` | 1.469.307 | Một sản phẩm trong một giỏ hàng |
| `demographics.parquet` | 801 | Nhân khẩu học của 801 trong 2.469 hộ |
| `products.parquet` | 92.331 | Sản phẩm |
| `campaigns.parquet` | 6.589 | Hộ nhận chiến dịch |
| `campaign_descriptions.parquet` | 27 | Mô tả chiến dịch |
| `coupons.parquet` | 116.204 | Sản phẩm được áp coupon |
| `coupon_redemptions.parquet` | 2.102 | Lượt dùng coupon |
| `promotions_sample.parquet` | 360.535 | Mẫu khuyến mại tại cửa hàng |

- Fetch tải file R và tạo Parquet bên cạnh, không dùng --month
- Topic `cj.transactions`, key `basket_id`, sắp theo `transaction_timestamp`
- Parquet giữ kiểu, mã định danh là chuỗi và tiền là số
- Có 640.457 dòng thuộc hộ thiếu nhân khẩu học, chiếm 43,6%
- Có 11.226 dòng sales_value ≤ 0, 8.869 dòng quantity ≤ 0
- Có 4.836 dòng không tìm thấy sản phẩm trong bảng tra, 534 thời điểm ngoài năm 2017
- Giảm giá trong bản gói R là số dương, bản nguồn gốc dùng số âm
- Bản nguồn hai năm cần điền biểu mẫu và nhận liên kết qua email, báo giảng viên nếu đổi sang bản này · [Nguồn gốc](https://www.dunnhumby.com/source-files/)
- Điều khoản dunnhumby dành cho nghiên cứu, cá nhân hoặc phi thương mại · Gói R ghi CC0 là công bố của tác giả gói, cần đối chiếu quyền của dữ liệu nguồn · [Điều khoản](https://www.dunnhumby.com/terms-and-conditions/)

## F · REES46 eCommerce Events

Nguồn REES46, hành vi mua mỹ phẩm từ 10/2019 đến 02/2020 · [Trang dữ liệu Kaggle](https://www.kaggle.com/datasets/mkechinov/ecommerce-events-history-in-cosmetics-shop)

```bash
docker compose run --rm fetch F
docker compose run --rm fetch F --month 2019-10 --month 2019-11
```

| File trong data/raw/F | Số sự kiện | Dung lượng |
|---|---:|---:|
| `cosmetics.zip` | Cả năm tháng | 451 MB |
| `2019-Oct.csv` | 4.102.283 | 483 MB |
| `2019-Nov.csv` | 4.635.837 | 546 MB |
| `2019-Dec.csv` | 3.533.286 | 415 MB |
| `2020-Jan.csv` | 4.264.752 | 502 MB |
| `2020-Feb.csv` | 4.156.682 | 489 MB |

- Fetch tải ZIP một lần, giải nén tháng được chọn, mặc định 10/2019
- Ngày 24/12/2026, máy lớp tải được ZIP và tháng đầu trong 55 giây mà không cần tài khoản
- Nếu Kaggle yêu cầu đăng nhập, tải thủ công vào data/raw/F/cosmetics.zip rồi chạy fetch lại
- CSV có chín cột dưới đây

| Cột | Ý nghĩa |
|---|---|
| `event_time` | Thời điểm UTC, độ chính xác đến giây |
| `event_type` | view, cart, remove_from_cart hoặc purchase |
| `product_id` | Mã sản phẩm |
| `category_id` | Mã nhóm sản phẩm |
| `category_code` | Tên nhóm, hầu hết bị thiếu ở bộ này |
| `brand` | Thương hiệu viết thường, có thể thiếu |
| `price` | Giá tại thời điểm sự kiện |
| `user_id` | Mã người dùng |
| `user_session` | Mã phiên, tạo phiên mới sau thời gian ngắt dài |

- Nguồn không có file dimension, cần dựng product/category/brand/user/session bằng batch
- Giá thay đổi theo thời gian, dim product có thể dùng SCD2
- Tháng đầu có 3.082 trong 41.899 sản phẩm đổi giá, cả năm tháng có 41.508 trong 54.571 sản phẩm đổi giá
- Topic `rees46.events`, key `user_id`, sắp theo `event_time` rồi số dòng trong file
- Một giây có thể có đến 213 sự kiện, số dòng giữ thứ tự gốc khi phát lại
- Giữ giá trị CSV dạng chuỗi, máy lớp phát tháng đầu trong 157 giây với --rate 0

| Phép kiểm tra tháng 10/2019 | Số dòng | Tỷ lệ |
|---|---:|---:|
| Trùng toàn bộ chín cột | 213.155 | 5,2% |
| category_code trống | 4.034.806 | 98,4% |
| brand trống | 1.659.261 | 40,4% |
| price ≤ 0 | 6.086 | 0,15% |
| user_session trống | 637 | 0,02% |
| event_time ngoài tháng | 0 | 0% |

- Dòng trùng nguồn có source_row khác nhau, khóa source_file + source_row chỉ bắt trùng do phát lại
- Muốn nhận diện dòng trùng nội dung, băm các cột và nêu chính sách gộp trong README
- Nguồn không có event ID
- Trang Kaggle yêu cầu ghi liên kết trang dữ liệu và REES46 Marketing Platform khi sử dụng, trường giấy phép ghi bản quyền thuộc tác giả gốc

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

- Với 2.000 message/giây, ba triệu chuyến NYC mất khoảng 26 phút
- Với --rate 0, máy lớp gửi trong 178 giây, Spark Streaming 2 core ghi Bronze trong 41 giây
- Job có thể bắt đầu trước, trong hoặc sau lúc producer phát, Kafka giữ message để đọc
- Khi tạo bài thử mới, chọn topic và namespace riêng để giữ bằng chứng lượt cũ
- Nếu xóa topic thử bằng rpk, cần dùng checkpoint mới vì offset cũ không còn tồn tại
