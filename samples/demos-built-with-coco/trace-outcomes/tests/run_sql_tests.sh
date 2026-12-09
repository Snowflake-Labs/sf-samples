#!/bin/bash
# Runs every tests/sql/*.sql via snow sql; prints PASS/FAIL lines.
cd "$(dirname "$0")/sql"
for f in *.sql; do echo "== $f"; snow sql -f "$f" --warehouse "${SNOWFLAKE_WAREHOUSE:-COCO_DEMOS_WH}" --format json 2>&1 | python3 -c "import sys,json,re; t=sys.stdin.read(); print('\n'.join(re.findall(r'\"RESULT\": \"([^\"]*)\"', t)) or t[-300:])"; done
