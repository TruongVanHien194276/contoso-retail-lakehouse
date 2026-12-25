"""Cấu hình sáu dataset của lớp

fetch.py và replay.py dùng chung cấu hình để thống nhất tên file và topic
Xem hướng dẫn tải và giấy phép trong DATASETS.md"""

# Thư mục dữ liệu gốc trong container, tương ứng ./data/raw trên máy
RAW_ROOT = "/data/raw"

# Mỗi dataset có một mục cấu hình
# fact_glob là mẫu tên file, fact_format là parquet hoặc csv
# CSV giữ dạng chuỗi, Bronze/Silver chịu trách nhiệm ép kiểu
# sort_by là cột sắp xếp, time_col dùng lọc --from và --to theo ngày ISO
# key_cols ghép bằng dấu | để tạo key Kafka, topic là nơi nhận dữ liệu
# numeric_cols chọn cột cài số âm, required_cols chọn cột cài null
SPECS = {
    "A": {
        "name": "NYC TLC Yellow Taxi",
        "fact_glob": "yellow_tripdata_*.parquet",
        "fact_format": "parquet",
        "sort_by": ["tpep_pickup_datetime"],
        "time_col": "tpep_pickup_datetime",
        # Dùng zone đón để phân phối và giữ thứ tự theo zone
        "key_cols": ["PULocationID"],
        "topic": "nyc.yellow_trips",
        "numeric_cols": ["trip_distance", "fare_amount", "total_amount"],
        "required_cols": [
            "tpep_pickup_datetime",
            "PULocationID",
            "DOLocationID",
        ],
    },
    "B": {
        "name": "Chicago Taxi Trips",
        "fact_glob": "taxi_trips_*_p*.csv",
        "fact_format": "csv",
        "sort_by": ["trip_start_timestamp", "trip_id"],
        "time_col": "trip_start_timestamp",
        "key_cols": ["trip_id"],
        "topic": "chicago.taxi_trips",
        "numeric_cols": ["trip_miles", "fare", "trip_total"],
        "required_cols": ["trip_id", "trip_start_timestamp", "taxi_id"],
    },
    "C": {
        "name": "BTS Airline On-Time Performance",
        "fact_glob": "On_Time_Reporting_*.csv",
        "fact_format": "csv",
        # CRSDepTime dạng hhmm theo giờ địa phương, ví dụ 0545
        # Thứ tự này theo đồng hồ từng sân bay, chưa quy về UTC
        "sort_by": [
            "FlightDate",
            "CRSDepTime",
            "Reporting_Airline",
            "Flight_Number_Reporting_Airline",
        ],
        "time_col": "FlightDate",
        "key_cols": [
            "FlightDate",
            "Reporting_Airline",
            "Flight_Number_Reporting_Airline",
            "Origin",
        ],
        "topic": "bts.flights",
        "numeric_cols": ["DepDelay", "ArrDelay", "Distance"],
        "required_cols": ["FlightDate", "Reporting_Airline", "Origin", "Dest"],
    },
    "D": {
        "name": "Contoso Data Generator V2",
        "fact_glob": "sales.csv",
        "fact_format": "csv",
        "sort_by": ["OrderDate", "OrderKey", "LineNumber"],
        "time_col": "OrderDate",
        # Các dòng cùng đơn vào chung partition và được sắp theo số dòng
        "key_cols": ["OrderKey"],
        "topic": "contoso.sales",
        "numeric_cols": ["Quantity", "UnitPrice", "NetPrice"],
        "required_cols": ["OrderKey", "CustomerKey", "ProductKey", "StoreKey"],
    },
    "E": {
        "name": "dunnhumby The Complete Journey",
        "fact_glob": "transactions.parquet",
        "fact_format": "parquet",
        "sort_by": ["transaction_timestamp", "basket_id", "product_id"],
        "time_col": "transaction_timestamp",
        "key_cols": ["basket_id"],
        "topic": "cj.transactions",
        "numeric_cols": ["quantity", "sales_value"],
        "required_cols": ["household_id", "basket_id", "product_id"],
    },
    "F": {
        "name": "REES46 eCommerce events, cosmetics shop",
        # Mỗi tháng một file theo tên nguồn, ví dụ 2019-Oct.csv
        "fact_glob": "20*-*.csv",
        "fact_format": "csv",
        # Một giây có nhiều sự kiện, dùng __row giữ thứ tự gốc trong cùng giây
        "sort_by": ["event_time", "__row"],
        "time_col": "event_time",
        # Sự kiện cùng người dùng vào chung partition theo thời gian
        "key_cols": ["user_id"],
        "topic": "rees46.events",
        "numeric_cols": ["price"],
        "required_cols": ["event_time", "event_type", "product_id", "user_id"],
    },
}
