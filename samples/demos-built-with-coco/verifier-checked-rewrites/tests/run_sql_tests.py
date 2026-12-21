"""Run every tests/sql/*.sql; a test passes when it returns 0 rows."""
import glob, os, subprocess, sys, json
here = os.path.dirname(__file__)
p = f = 0
def _ok(out):
    # pass when 0 rows, or one row whose single value is PASS
    if out == []: return True
    if isinstance(out, list) and len(out) == 1 and isinstance(out[0], dict): return list(out[0].values()) == ["PASS"]
    return False

for path in sorted(glob.glob(os.path.join(here, "sql", "*.sql"))):
    sql = open(path).read()
    r = subprocess.run(["snow", "sql", "-q", sql, "--format", "json", "--warehouse", "COCO_DEMOS_WH"], capture_output=True, text=True)
    ok = r.returncode == 0 and _ok(json.loads(r.stdout or "[]"))
    print(("PASS " if ok else "FAIL ") + os.path.basename(path), "" if ok else (r.stdout + r.stderr)[:200].replace("\n", " "))
    p += ok; f += not ok
print(f"{p}/{p+f} passed"); sys.exit(1 if f else 0)
