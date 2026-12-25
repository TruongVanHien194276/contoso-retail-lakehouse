# Slide bảo vệ

- `Contoso-Retail-Lakehouse-Defense.pptx`: 5 slide gồm cả bìa
- `Contoso-Retail-Lakehouse-Defense.pdf`: bản xem nhanh từ PPTX cuối
- Bảng, biểu đồ và sơ đồ trong PPTX sửa được, biểu đồ có workbook nhúng
- Số liệu lấy từ báo cáo chạy thật của pipeline và backtest
- RAM/tốc độ trên slide giữ lượt đo ban đầu, lượt đo lại ở `docs/results-stages-6-7.md`, WAPE của bốn model giữ nguyên
- Thuyết trình theo `docs/defense-demo.md`

## Nguồn dựng

- `build.mjs` đọc bằng chứng và dựng slide bằng Artifact Tool trong runtime Codex
- `add_chart_sources.py` thêm nguồn vào workbook nhúng và đồng bộ cache biểu đồ
- `export_pdf.mjs` mở PPTX cuối rồi xuất PDF bằng font Arial của máy
- Các script dựng slide cần runtime trình chiếu của Codex, không thuộc môi trường chạy pipeline
- Clone repo để làm project chỉ cần dùng PPTX/PDF đã xuất, không cần cài runtime này

## Kiểm tra bản xuất

- Đúng 5 slide, không có slide phụ sau cùng
- Package integrity và layout không có lỗi
- Font Arial, hai bảng native và một biểu đồ native có tham chiếu workbook khớp cache
- Đã nhập lại PPTX cuối bằng Artifact Tool, render và xem cả 5 trang
- Chưa kiểm bằng Microsoft PowerPoint trên Windows
