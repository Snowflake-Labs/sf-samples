-- expect 0 rows: every item attempted once in the latest run, latency positive, pass graded in SQL
SELECT 'bad' FROM COCO_DEMOS.AGENT_TEAM_SCALING.AGENT_ATTEMPT
WHERE run_id=(SELECT MAX(run_id) FROM COCO_DEMOS.AGENT_TEAM_SCALING.AGENT_ATTEMPT)
HAVING COUNT(DISTINCT item_id)<>40 OR MIN(latency_ms)<=0 OR COUNT_IF(passed IS NULL)>0;
