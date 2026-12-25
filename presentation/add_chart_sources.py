"""Ghi nguồn ngoài vùng dữ liệu của workbook nhúng trong slide"""

import io
import sys
import zipfile
from copy import copy
from pathlib import Path
from xml.etree import ElementTree as ET

from openpyxl import load_workbook
from openpyxl.styles import Alignment


def main():
    path = Path(sys.argv[1])
    output = path.with_suffix(".sources.pptx")

    # Đồng bộ cache từ ô đã lưu để PowerPoint không giữ số cũ
    chart_ns = {"c": "http://schemas.openxmlformats.org/drawingml/2006/chart"}
    sheet_ns = {
        "s": "http://schemas.openxmlformats.org/spreadsheetml/2006/main"
    }
    numeric_values = []

    with zipfile.ZipFile(path) as source:
        embedded = next(
            name for name in source.namelist() if name.endswith(".xlsx")
        )
        book = load_workbook(io.BytesIO(source.read(embedded)))
        saved = io.BytesIO()
        book.save(saved)

        with zipfile.ZipFile(saved) as workbook:
            sheet = ET.fromstring(workbook.read("xl/worksheets/sheet1.xml"))
            for address in ("B2", "B3"):
                cell = sheet.find(f'.//s:c[@r="{address}"]/s:v', sheet_ns)
                numeric_values.append(cell.text)

    with (
        zipfile.ZipFile(path) as source,
        zipfile.ZipFile(output, "w") as target,
    ):
        for item in source.infolist():
            content = source.read(item.filename)

            if item.filename.endswith("chart1.xml"):
                chart = ET.fromstring(content)
                values = chart.findall(".//c:numCache/c:pt/c:v", chart_ns)

                for cell, value in zip(values, numeric_values, strict=True):
                    cell.text = value

                content = ET.tostring(
                    chart, encoding="utf-8", xml_declaration=True
                )

            if "/embeddings/" in item.filename and item.filename.endswith(
                ".xlsx"
            ):
                book = load_workbook(io.BytesIO(content))
                sheet = book.active
                sheet.cell(1, 1).value = "Kênh bán"
                row = sheet.max_row + 2
                sheet.cell(row, 1).value = (
                    "Nguồn: Contoso SQLBI, doanh số tháng 01/2024. "
                    "Tỷ trọng doanh thu USD theo kênh, tổng hợp bởi project "
                    "trong artifacts/evidence/business_insights.json"
                )
                sheet.merge_cells(
                    start_row=row, start_column=1, end_row=row, end_column=2
                )
                sheet.cell(row, 1).alignment = Alignment(
                    wrap_text=True, vertical="top"
                )
                sheet.row_dimensions[row].height = 70
                sheet.column_dimensions["A"].width = 25
                sheet.column_dimensions["B"].width = 30

                for cells in sheet:
                    for cell in cells:
                        if cell.value is not None:
                            font = copy(cell.font)
                            font.name = "Arial"
                            cell.font = font

                saved = io.BytesIO()
                book.save(saved)
                content = saved.getvalue()

            target.writestr(item, content)

    output.replace(path)


if __name__ == "__main__":
    main()
