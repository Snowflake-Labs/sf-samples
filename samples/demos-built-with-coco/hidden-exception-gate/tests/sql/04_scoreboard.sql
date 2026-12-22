-- PASS when the scoreboard has the 2 cohorts and its counts add up to 40
SELECT IFF(COUNT(*)=2 AND SUM(requests)=40 AND SUM(ready_to_use)<=40 AND SUM(wrong_shipped_gated)<=SUM(wrong_shipped_naive),'PASS','FAIL') FROM COCO_DEMOS.HIDDEN_EXCEPTION_GATE.EXCEPTION_SCOREBOARD;
