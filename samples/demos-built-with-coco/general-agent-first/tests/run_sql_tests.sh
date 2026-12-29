#!/bin/bash
# Runs every tests/sql/*.sql; each returns one RESULT row PASS or FAIL.
cd "$(dirname "$0")/sql"; pass=0; total=0
for f in *.sql; do total=$((total+1))
  out=$(snow sql --warehouse "${SNOWFLAKE_WAREHOUSE:-COCO_DEMOS_WH}" -f "$f" --format json 2>&1)
  if echo "$out" | grep -q '"PASS"'; then pass=$((pass+1)); echo "PASS $f"; else echo "FAIL $f: $(echo "$out" | grep -o 'error.*' | head -1 | cut -c1-120)"; fi
done; echo "sql tests: $pass/$total"
