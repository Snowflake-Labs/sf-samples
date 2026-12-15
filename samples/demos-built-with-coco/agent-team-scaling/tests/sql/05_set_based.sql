-- expect 0 rows: a real set-based run exists, graded 40 items, faster than sequential sum
SELECT 'bad' FROM COCO_DEMOS.AGENT_TEAM_SCALING.SET_BASED_RUN r
WHERE r.items<>40 OR r.wall_ms >= (SELECT wall_ms FROM COCO_DEMOS.AGENT_TEAM_SCALING.TEAM_SCOREBOARD WHERE team_size=1)
UNION ALL SELECT 'missing' WHERE NOT EXISTS (SELECT 1 FROM COCO_DEMOS.AGENT_TEAM_SCALING.SET_BASED_RUN);
