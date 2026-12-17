"""Run SQL assertion files; each returns a single PASS/FAIL value."""
import json, subprocess, sys
ok = 0
files = sys.argv[1:]
for f in files:
    sql = "USE WAREHOUSE COCO_DEMOS_WH; " + open(f).read()
    r = subprocess.run(["snow", "sql", "--enable-templating", "NONE", "-q", sql, "--format", "json"], capture_output=True, text=True)
    try:
        val = list(json.loads(r.stdout)[-1][0].values())[0]
    except Exception:
        val = "FAIL (" + (r.stderr or r.stdout).strip().splitlines()[-1][:120] + ")" if (r.stderr or r.stdout).strip() else "FAIL"
    ok += val == "PASS"
    print(f"{f}: {val}")
print(f"{ok}/{len(files)} passed")
