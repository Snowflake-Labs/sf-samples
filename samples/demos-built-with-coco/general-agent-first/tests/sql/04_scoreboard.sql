-- scoreboard has 4 verticals with counts in range 0..6
SELECT IFF(COUNT(*)=4 AND MIN(general_correct)>=0 AND MAX(general_correct)<=6 AND MIN(bespoke_correct)>=0 AND MAX(bespoke_correct)<=6,'PASS','FAIL') AS result
FROM COCO_DEMOS.GENERAL_AGENT_FIRST.VERTICAL_SCOREBOARD;
