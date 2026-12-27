-- PASS when every classify_request effect holds one of the three labels
SELECT IFF(COUNT(*) > 0 AND COUNT_IF(DETAIL IN ('standard refund','needs manager review','possible fraud')) = COUNT(*), 'PASS', 'FAIL') AS RESULT
FROM COCO_DEMOS.RESUMABLE_AGENT_RUNS.TOOL_EFFECT WHERE TOOL = 'classify_request';
