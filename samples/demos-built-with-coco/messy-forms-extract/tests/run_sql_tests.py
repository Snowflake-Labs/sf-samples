"""Run every tests/sql/*.sql file; each returns one RESULT value PASS/FAIL."""
import glob, json, os, subprocess, sys
here = os.path.dirname(os.path.abspath(__file__)); ok = 0; files = sorted(glob.glob(os.path.join(here, 'sql', '*.sql')))
for f in files:
    p = subprocess.run(['snow', 'sql', '-f', f, '--format', 'json', '--warehouse', 'COCO_DEMOS_WH'], capture_output=True, text=True, timeout=300)
    try:
        res = json.loads(p.stdout)[0]['RESULT']
    except Exception:
        res = 'ERROR: ' + (p.stderr or p.stdout).strip().splitlines()[-1][:160] if (p.stderr or p.stdout).strip() else 'ERROR'
    ok += res == 'PASS'; print(f'{os.path.basename(f)}: {res}')
print(f'SQL tests: {ok}/{len(files)} passed'); sys.exit(0 if ok == len(files) else 1)
