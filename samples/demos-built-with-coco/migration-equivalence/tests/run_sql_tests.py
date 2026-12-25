"""Run every tests/sql/*.sql against COCO_DEMOS.MIGRATION_EQUIVALENCE; a test passes when it returns 0 rows."""
import glob, json, os, subprocess, sys
here = os.path.dirname(os.path.abspath(__file__))
passed = 0; files = sorted(glob.glob(os.path.join(here, "sql", "*.sql")))
for f in files:
    sql = "USE SCHEMA COCO_DEMOS.MIGRATION_EQUIVALENCE; USE WAREHOUSE COCO_DEMOS_WH;\n" + open(f).read()
    r = subprocess.run(["snow", "sql", "-q", sql, "--format", "json"], capture_output=True, text=True)
    ok = r.returncode == 0 and json.loads(r.stdout)[-1] == []
    passed += ok; print(("PASS " if ok else "FAIL ") + os.path.basename(f) + ("" if ok else " " + (r.stdout + r.stderr)[-300:]))
print(f"{passed}/{len(files)} passed"); sys.exit(0 if passed == len(files) else 1)
