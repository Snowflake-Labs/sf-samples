import sys, os; sys.path.insert(0, os.path.join(os.path.dirname(__file__),'..','..','src'))
from seed import findings
def test_count(): assert len(findings())==48
def test_families(): assert {r['expected_family'] for r in findings()}=={'RSA','ECC','POST_QUANTUM','SYMMETRIC'}
def test_deterministic(): assert findings()==findings()
def test_pq_needs_no_migration(): assert all(r['migration_years']<=1 for r in findings() if r['expected_family']=='POST_QUANTUM')
