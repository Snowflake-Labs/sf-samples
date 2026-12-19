"""Run every tests/sql/*.sql; each returns one PASS/FAIL value."""
import glob, os, snowflake.connector
c = snowflake.connector.connect(connection_name="default", warehouse="COCO_DEMOS_WH")
ok = 0; files = sorted(glob.glob(os.path.join(os.path.dirname(__file__), "sql", "*.sql")))
for f in files:
    try: r = c.cursor().execute(open(f).read()).fetchone()[0]
    except Exception as e: r = "FAIL (" + str(e).splitlines()[0][:110] + ")"
    ok += r == "PASS"; print(os.path.basename(f), r)
print(f"{ok}/{len(files)} passed")
