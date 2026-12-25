#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
exec docker compose -f docker-compose.yml -f compose.lite.yml run --rm --no-deps --use-aliases --service-ports spark \
  --master 'local[2]' --driver-memory 1g \
  --conf spark.driver.host=spark --conf spark.driver.bindAddress=0.0.0.0 \
  --conf spark.sql.shuffle.partitions=2 --conf spark.default.parallelism=2 \
  --conf spark.databricks.delta.snapshotPartitions=2 \
  --conf spark.sql.adaptive.enabled=true "$@"
