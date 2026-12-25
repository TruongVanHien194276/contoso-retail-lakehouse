#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
mkdir -p data/raw/D
archive=data/raw/D/csv-1m.7z
if [ ! -f "$archive" ]; then
  curl --fail --location --retry 2 \
    'https://github.com/sql-bi/Contoso-Data-Generator-V2-Data/releases/download/ready-to-use-data/csv-1m.7z' \
    --output "$archive.part"
  mv "$archive.part" "$archive"
fi
if [ ! -f data/raw/D/sales.csv ]; then
  bsdtar -xf "$archive" -C data/raw/D
fi
test -s data/raw/D/sales.csv
