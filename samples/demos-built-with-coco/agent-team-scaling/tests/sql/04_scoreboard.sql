-- expect 0 rows: 5 team sizes; same final score; bigger teams never slower to 95%
WITH s AS (SELECT * FROM COCO_DEMOS.AGENT_TEAM_SCALING.TEAM_SCOREBOARD)
SELECT 'count' FROM s HAVING COUNT(*)<>5 OR COUNT(DISTINCT final_solved)<>1
UNION ALL
SELECT 'monotonic' FROM s a JOIN s b ON b.team_size>a.team_size WHERE b.ms_to_95pct>a.ms_to_95pct;
