"""Run tests/sql/*.sql via the cortex/snow connection; each returns one RESULT row PASS/FAIL."""
import glob, json, subprocess, sys, os
here = os.path.dirname(os.path.abspath(__file__))
ok = 0; files = sorted(glob.glob(os.path.join(here, 'sql', '*.sql')))
for f in files:
    sql = open(f).read()
    r = subprocess.run(['snow', 'sql', '--warehouse', 'COCO_DEMOS_WH', '-q', sql, '--format', 'json'], capture_output=True, text=True)
    try:
        out = json.loads(r.stdout); out = out[-1] if isinstance(out[0], list) else out; res = out[0]['RESULT']
    except Exception:
        txt = ' '.join((r.stdout + r.stderr).split()); i = txt.find('rror'); res = 'ERROR ' + txt[max(i-5,0):i+140]
    print(os.path.basename(f), res); ok += res == 'PASS'
print(f'{ok}/{len(files)} passed'); sys.exit(0 if ok == len(files) else 1)
