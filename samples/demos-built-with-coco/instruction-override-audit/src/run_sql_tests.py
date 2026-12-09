"""Run every tests/sql/*.sql file; each returns one row with a RESULT column of PASS or FAIL."""
import glob, os, sys
import snowflake.connector

def load_tests(folder):
    return [(os.path.basename(p), open(p).read().strip().rstrip(';')) for p in sorted(glob.glob(os.path.join(folder, '*.sql')))]

def verdict(rows):
    return 'PASS' if rows and str(rows[0][0]).upper() == 'PASS' else 'FAIL'

def main():
    folder = os.path.join(os.path.dirname(__file__), '..', 'tests', 'sql')
    # Uses a named connection from ~/.snowflake/connections.toml (default: "default").
    con = snowflake.connector.connect(connection_name=os.environ.get('SNOWFLAKE_CONNECTION', 'default'),
                                      warehouse=os.environ.get('SNOWFLAKE_WAREHOUSE', 'COCO_DEMOS_WH'))
    passed = 0; tests = load_tests(folder)
    for name, sql in tests:
        try:
            r = verdict(con.cursor().execute(sql).fetchall())
        except Exception as e:
            r = f'FAIL ({str(e).splitlines()[0][:90]})'
        passed += r == 'PASS'; print(f'{name}: {r}')
    print(f'{passed}/{len(tests)} passed'); return 0 if passed == len(tests) else 1

if __name__ == '__main__':
    sys.exit(main())
