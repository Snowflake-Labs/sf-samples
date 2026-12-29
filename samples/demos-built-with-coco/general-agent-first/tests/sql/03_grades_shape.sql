-- grade is boolean for every attempt and MATH bespoke (plain SQL) is always right with 0 model calls
SELECT IFF(SUM(IFF(is_correct IS NULL,1,0))=0
  AND MIN(IFF(vertical='MATH' AND strategy='BESPOKE', is_correct::INT, 1))=1
  AND MAX(IFF(vertical='MATH' AND strategy='BESPOKE', model_calls, 0))=0,'PASS','FAIL') AS result
FROM COCO_DEMOS.GENERAL_AGENT_FIRST.GRADED_ATTEMPT WHERE run_id='stored';
