import os, sys, tempfile
sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..', '..', 'src'))
from run_sql_tests import load_tests, verdict

def test_load_tests_sorted_and_strips_semicolon():
    d = tempfile.mkdtemp()
    open(os.path.join(d, '02_b.sql'), 'w').write('SELECT 2;')
    open(os.path.join(d, '01_a.sql'), 'w').write('SELECT 1;\n')
    assert load_tests(d) == [('01_a.sql', 'SELECT 1'), ('02_b.sql', 'SELECT 2')]

def test_verdict():
    assert verdict([('PASS',)]) == 'PASS'
    assert verdict([('FAIL',)]) == 'FAIL'
    assert verdict([]) == 'FAIL'
