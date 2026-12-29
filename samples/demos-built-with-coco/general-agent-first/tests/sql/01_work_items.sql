-- 24 work items, 6 per vertical, gold answers present
SELECT IFF(COUNT(*)=24 AND COUNT(DISTINCT vertical)=4 AND MIN(c)=6 AND MAX(c)=6 AND SUM(IFF(gold_answer IS NULL,1,0))=0,'PASS','FAIL') AS result
FROM (SELECT vertical, gold_answer, COUNT(*) OVER (PARTITION BY vertical) c FROM COCO_DEMOS.GENERAL_AGENT_FIRST.WORK_ITEM);
