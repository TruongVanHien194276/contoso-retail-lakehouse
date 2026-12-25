# Bảng nghiệm thu hoàn thiện project

- [x] Giai đoạn 0–2: môi trường, khảo sát, Kafka/Delta streaming, cài lỗi và phát lại
- [x] Giai đoạn 3: dimension, Gold, khóa thay thế, hai vai trò ngày, đối soát FX
- [x] Giai đoạn 4 tại máy: hai DAG thành công, batch cùng ngày chạy hai lần, triển khai thử
- [x] Giai đoạn 5: chín trang business, thêm trang CDC và dự báo, tổng 11 trang
- [x] GitHub: repo đích đã xác định, Git HTTPS trên máy có quyền push qua kiểm tra dry-run
- [x] Mô hình: pin revision, tải ba mô hình, thử Chronos-3 Tiny thành công trên CPU
- [x] CDC: snapshot/thêm/sửa/xóa thật, Iceberg time travel, schema evolution, reapply và đối soát PostgreSQL
- [x] CDC qua Airflow và trang vận hành trên dashboard
- [x] Lịch sử 01–06/2024 đi qua Kafka → Spark → Delta, Gold khớp nguồn
- [x] Đánh giá bốn mô hình trên cùng validation/test và ghi RAM/thời gian
- [x] Trang dự báo, so sánh model và dải P10/P50/P90
- [x] Validator ML đối chiếu actual với Gold, tính lại metric và kiểm lịch không rò rỉ tương lai
- [x] Nghiệm thu 6–7 bằng một lệnh, đủ 23 test, staging có CDC/ML và HTTP healthy
- [x] CI tích hợp từ fixture nhỏ, workflow phát hành và triển khai thử tại máy
- [x] Bộ demo 6 phút, phát lại 100 bản tin giữ nguyên Silver
- [x] Kiểm thử toàn bộ, loại dữ liệu/checkpoint/model/secret khỏi Git
- [x] Năm slide bảo vệ, bảng và biểu đồ sửa được, PPTX/PDF đã xuất và kiểm tra
- [x] Commit ngắn gọn, push và theo dõi kết quả CI trên GitHub Actions
