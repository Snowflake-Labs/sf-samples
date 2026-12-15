-- expect 0 rows: 40 work items, no null answer keys
SELECT 'bad' FROM COCO_DEMOS.AGENT_TEAM_SCALING.WORK_ITEM HAVING COUNT(*)<>40 OR COUNT_IF(expected_total IS NULL)>0;
