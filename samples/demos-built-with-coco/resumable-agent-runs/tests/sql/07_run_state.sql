-- PASS when the RUN_STATE dynamic table has one row per stored run and lane after recovery
SELECT IFF(COUNT(*) = 72, 'PASS', 'FAIL: ' || COUNT(*)) AS RESULT FROM COCO_DEMOS.RESUMABLE_AGENT_RUNS.RUN_STATE
WHERE RUN_ID LIKE 'R%' AND LANE IN ('ATTEMPT1','RESTART','JOURNAL');
