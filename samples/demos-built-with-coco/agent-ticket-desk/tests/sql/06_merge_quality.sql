-- at the default threshold the desk yields 10-14 tickets and no ticket mixes two true issues
SELECT IFF(tickets BETWEEN 10 AND 14 AND mixed_tickets=0,'PASS','FAIL') AS result
FROM TABLE(COCO_DEMOS.AGENT_TICKET_DESK.MERGE_QUALITY_AT(COCO_DEMOS.AGENT_TICKET_DESK.DEFAULT_THRESHOLD()));
