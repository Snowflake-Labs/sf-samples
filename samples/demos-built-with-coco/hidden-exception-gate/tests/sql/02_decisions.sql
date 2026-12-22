-- PASS when every request has exactly one agent decision with a valid action
SELECT IFF(COUNT(*)=40 AND COUNT_IF(action NOT IN ('APPROVE','ESCALATE'))=0 AND COUNT(DISTINCT request_id)=40,'PASS','FAIL') FROM COCO_DEMOS.HIDDEN_EXCEPTION_GATE.AGENT_DECISIONS;
