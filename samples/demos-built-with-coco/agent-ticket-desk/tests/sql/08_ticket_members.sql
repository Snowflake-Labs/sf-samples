-- every report belongs to exactly one ticket
SELECT IFF(COUNT(*)=27 AND COUNT(DISTINCT report_id)=27,'PASS','FAIL') AS result FROM COCO_DEMOS.AGENT_TICKET_DESK.TICKET_MEMBER;
