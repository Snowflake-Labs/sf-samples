import sys, os; sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "..", "src"))
from lanes import finish_times, ms_to_fraction
def test_one_agent_is_cumulative(): assert finish_times([1,2,3],1)==[1,3,6]
def test_round_robin(): assert finish_times([1,2,3,4],2)==[1,2,4,6]
def test_bigger_team_not_slower():
    lat=[5,3,8,2,7,4,6,1]; p=[1]*8
    assert ms_to_fraction(lat,p,8) <= ms_to_fraction(lat,p,2) <= ms_to_fraction(lat,p,1)
def test_95pct_threshold(): assert ms_to_fraction([1,1,1,1],[1,1,1,0],1)==3
