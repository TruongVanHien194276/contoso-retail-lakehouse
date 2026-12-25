"""Kiểm app từ thư mục đã triển khai, không phụ thuộc số dòng Contoso thật"""

import argparse
import json
import sys
from pathlib import Path

from streamlit.testing.v1 import AppTest


ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from dashboard.data import read_fact, snapshot


PAGES = [
    "Bán hàng",
    "Xu hướng",
    "Sản phẩm",
    "Khách hàng",
    "Thị trường",
    "Chiết khấu",
    "Biên lãi",
    "Giao hàng",
    "Chất lượng dữ liệu",
    "Vận hành CDC",
    "Dự báo & mô hình",
]


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--expected", type=int, required=True)
    args = parser.parse_args()

    manifest, paths = snapshot()
    rows = len(read_fact(paths["fact_sales_line"]))
    assert rows == args.expected

    app = AppTest.from_file(ROOT / "dashboard/app.py").run(timeout=60)
    assert not app.exception

    for name in PAGES:
        app.sidebar.selectbox[0].select(name).run(timeout=60)
        assert not app.exception, name

    result = {
        "passed": True,
        "rows": rows,
        "source_snapshot": manifest["run_id"],
        "pages": PAGES,
        "cdc_data_present": (ROOT / "data/exports/ops/manifest.json").exists(),
        "ml_data_present": (
            ROOT / "artifacts/ml/selected_model.json"
        ).exists(),
    }
    target = ROOT / "artifacts/evidence/app_smoke.json"
    target.parent.mkdir(parents=True, exist_ok=True)
    target.write_text(json.dumps(result, indent=2))

    print(json.dumps(result, indent=2))


if __name__ == "__main__":
    main()
