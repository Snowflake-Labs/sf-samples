"""Run tests/sql/*.sql via the cortex/snow-less path: prints file -> PASS/FAIL. Uses snowflake connector from env token."""
import glob, os, sys
def run(cur, d):
    res = {}
    for f in sorted(glob.glob(os.path.join(d, "*.sql"))):
        sql = open(f).read()
        try:
            cur.execute(sql); rows = cur.fetchall(); res[os.path.basename(f)] = "PASS" if not rows else f"FAIL {rows[:3]}"
        except Exception as e:
            res[os.path.basename(f)] = f"FAIL {str(e)[:120]}"
    return res
