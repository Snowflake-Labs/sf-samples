#!/bin/bash
# Runs every SQL test on COCO_DEMOS_WH; each prints PASS or FAIL
for f in "$(dirname "$0")"/tests/sql/*.sql; do echo "$(basename $f): $(snow sql -f "$f" --format csv --warehouse "${SNOWFLAKE_WAREHOUSE:-COCO_DEMOS_WH}" 2>&1 | tail -1)"; done
