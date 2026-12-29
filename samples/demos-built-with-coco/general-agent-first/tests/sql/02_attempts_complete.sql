-- every item has exactly one GENERAL and one BESPOKE attempt in the stored run, all answered
SELECT IFF(COUNT(*)=48 AND COUNT(DISTINCT item_id||strategy)=48 AND SUM(IFF(answer IS NULL,1,0))=0,'PASS','FAIL') AS result
FROM COCO_DEMOS.GENERAL_AGENT_FIRST.ATTEMPT WHERE run_id='stored';
