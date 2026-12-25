"""Chạy producer lớp trên Mac, đọc file đã cắt theo tháng"""

import os
import runpy
import sys
from pathlib import Path

root = Path(__file__).resolve().parents[1]
os.environ.setdefault("KAFKA_BOOTSTRAP", "localhost:19092")
sys.path.insert(0, str(root / "tools"))
import datasets

month = os.environ.get("REPLAY_MONTH", "2024-01")
# Trỏ producer của lớp đến file tháng đã cắt
datasets.RAW_ROOT = str(root / "data/replay" / month / "source")
runpy.run_path(str(root / "tools/replay.py"), run_name="__main__")
