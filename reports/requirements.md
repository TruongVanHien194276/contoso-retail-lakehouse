# Đối chiếu B27, B28 và B29

- Đối chiếu theo ba PPTX người học cung cấp, số trang tính theo thứ tự trình chiếu
- Tài liệu rubric rời được slide nhắc tới chưa có trong bộ nguồn, không suy diễn yêu cầu ngoài ba slide
- Bảng này ghi phần đã làm và bằng chứng, không tự cho điểm

| Yêu cầu | Chỗ triển khai | Kết quả / cách kiểm |
|---|---|---|
| B27: chọn option, nêu bài toán và nguồn | README, DATASETS | Option D, Contoso SQLBI, nguồn và MIT, không đưa raw lên Git |
| B27: xác định grain, khóa, event time | README Giai đoạn 1–2, notebook | Một dòng hàng, OrderKey + LineNumber, OrderDate |
| B27: profile bằng số | `prepare_data.py`, `profile_source.py` | 41.583 dòng tháng 01, kiểm khóa, ngày, giá và tham chiếu |
| B27: Option D phải cài lỗi | Producer và `validate_stages.py` | 5.116 bản tin, 76 quarantine, có lỗi theo sáu luật |
| B27: ít nhất bốn luật, có lý do xử lý | `config/silver_rules.yml`, README | Sáu luật: JSON, khóa, tham chiếu, số lượng, giá, ngày |
| B27/B28: Bronze/Silver/Gold tách bạch | `jobs/pipeline.py`, `jobs/batch.py` | Đường dẫn riêng theo tầng và namespace, DIM batch tách fact streaming |
| B27/B28: Kafka → Spark Structured Streaming | `jobs/pipeline.py` | Kafka `readStream`, schema JSON tường minh, hai `writeStream` |
| B28: checkpoint cùng chống trùng | Checkpoint Bronze/Silver, `foreachBatch` MERGE | 5.000 dòng phát lại không tăng 41.583 khóa Silver |
| B28: dừng giữa chừng, tiếp tục | `scripts/check_live.py` | 10.200 bản tin Bronze, 5.000 khóa Silver, không mất/nhân đôi |
| B28: Silver không còn vi phạm | `verify_stage2.py` | `silver_violations=0`, audit và quarantine riêng, không giấu dòng lỗi |
| B28: DIM nạp batch hai lần | `batch.py`, hai lượt `contoso_batch` | Số dòng và khóa DIM giữ nguyên, MERGE Type 1 |
| B28: surrogate key, fact gọn | `star_model.py`, `publish_star.py` | `fact_sales_star` giữ khóa thay thế và measures, bản rộng chỉ phục vụ đọc |
| B28: role-playing và dim ngày tự sinh | `batch.py`, `publish_star.py` | `placed` và `delivered` nối cùng `dim_date`, có Unknown |
| B28: Unknown không làm mất fact | Kiểm FK và join dimension | 41.583 dòng core và 201.510 history trước/sau join |
| B28: Gold metric đúng nghiệp vụ | `batch.py`, `dashboard/business.py` | Ba KPI theo ngày, cửa hàng, danh mục, AOV và margin có đúng mẫu số |
| B28: ít nhất hai tính năng open table | Delta MERGE/time travel, Iceberg MERGE/snapshot/schema evolution | Đọc Delta version 0, Iceberg snapshot cũ, thêm `sla_note`, reapply không đổi |
| B28: lý do dùng tính năng | README Giai đoạn 2, 3, 3B | MERGE chặn phát lại, snapshot kiểm lịch sử, schema evolution nhận cột mới |
| B28: hai DAG và Graph có phụ thuộc | `contoso_streaming`, `contoso_batch` | Streaming hai task, batch bốn task, thêm DAG CDC ba task |
| B28: submit Spark lên cluster | SparkSubmitOperator, standalone master/worker | Các lượt Airflow thành công có application ID |
| B28: lịch, retry, chống chạy chồng | DAG config và pool `spark_one_job` | Retry 1, khoảng chờ, max active run 1, pool một slot |
| B28: chạy lại cùng ngày không đổi | Hai lượt batch ngày 02/01/2024 | Gold, số lượng, doanh thu, DIM giữ nguyên |
| B28: repo sạch chạy theo README | Workflow GitHub và fixture CI | Cài bằng uv.lock, build Spark, Kafka/Delta, CDC/Iceberg, giải nén gói và mở app |
| B28: README có thiết kế, luật, query, RAM | README và docs theo giai đoạn | Có lệnh, input/output từng bước, sơ đồ Mermaid và cấu hình M3 8 GB |
| B28: BI đọc Gold, có biểu đồ/nhận định | Streamlit, DuckDB, Plotly | 11 trang, bảng, CSV, bộ lọc, Pareto/ABC/Lorenz/heatmap/violin/waterfall |
| B29: tối đa năm slide | `presentation/` | Đúng 5 trang gồm cả bìa, PPTX có bảng/biểu đồ sửa được và PDF |
| B29: demo, có phép thử phát lại | `docs/defense-demo.md` | Lịch demo 6 phút, phát lại 100 dòng thực đo 73,26 giây |
| B29: không xóa checkpoint để né lỗi | Script demo và hướng dẫn xử lý lỗi | Giữ checkpoint, ghi before/after, dùng log và nói rõ phạm vi lượt chạy |
| B29: nộp repo | Repo do người học chỉ định | Đã push bằng Git HTTPS, giữ nguyên quyền chia sẻ public theo repo được cung cấp |

## Phần bổ sung theo yêu cầu project

- Apache Kafka KRaft + PostgreSQL logical WAL + Debezium thật, không mô phỏng message CDC bằng tay
- Iceberg lưu current policy, giữ tombstone nghiệp vụ và offset để chống làm sống lại dòng đã xóa
- Lịch sử sáu tháng đi qua Kafka/Spark/Delta, dùng Gold làm nguồn forecast
- Chronos-2 Small, Chronos-3 Mini, Chronos-3 Tiny và baseline, pin revision và chạy CPU tuần tự
- Chọn top nhóm trước thời gian đánh giá, context không đi qua cutoff, không dùng test để chọn model
- So MAE/RMSE/WAPE/bias/pinball/coverage, độ rộng dải, RAM và inference
- CI tích hợp dùng fixture riêng, CD thử gói đã kiểm SHA-256, không mang dữ liệu cá nhân vào Git

## Phạm vi cần trình bày đúng

- Chưa có file rubric rời để xác nhận thêm các chi tiết chỉ nằm trong tài liệu đó
- Demo 6 phút dùng image và dữ liệu đã chuẩn bị, không đủ để build lại image hoặc chạy cả batch 8–10 phút
- Kịch bản đã có hai lượt batch trước giờ demo, Graph hiển thị các lượt thật đã lưu
- Thời gian/RAM model là số đo trên M3, không đại diện mọi máy
- Không triển khai HA nhiều node, production cloud hoặc fine-tune model trong phạm vi máy 8 GB
- Quyền repo, thời hạn nộp và người nhận do người học quyết định
