import json, subprocess, sys
from pathlib import Path
SRC = Path(__file__).resolve().parents[2] / 'src' / 'make_forms.py'

def test_generator_writes_12_forms_with_hard_cases(tmp_path):
    subprocess.run([sys.executable, str(SRC), str(tmp_path)], check=True)
    keys = json.loads((tmp_path / 'answer_key.json').read_text())
    assert len(keys) == 12 and len(list(tmp_path.glob('claim_*.png'))) == 12
    for k in keys:
        assert set(k['fields']) == {'claim_number', 'customer_name', 'purchase_date', 'product', 'issues', 'express_shipping', 'total'}
        assert sum(1 for p in k['parts'] if p['unit_price'] == '') == 1  # exactly one empty cell
        assert abs(sum(float(p['line_total']) for p in k['parts']) - float(k['fields']['total'])) < 0.01

def test_generator_is_deterministic(tmp_path):
    a, b = tmp_path / 'a', tmp_path / 'b'
    for d in (a, b): subprocess.run([sys.executable, str(SRC), str(d)], check=True)
    assert (a / 'answer_key.json').read_text() == (b / 'answer_key.json').read_text()
