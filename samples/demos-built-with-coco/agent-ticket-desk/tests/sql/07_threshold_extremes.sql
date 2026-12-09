-- threshold 1.0 merges nothing (27 tickets); lower thresholds never produce more tickets
SELECT IFF(a.tickets=27 AND b.tickets<=a.tickets,'PASS','FAIL') AS result
FROM TABLE(COCO_DEMOS.AGENT_TICKET_DESK.MERGE_QUALITY_AT(1.0::FLOAT)) a, TABLE(COCO_DEMOS.AGENT_TICKET_DESK.MERGE_QUALITY_AT(0.5::FLOAT)) b;
