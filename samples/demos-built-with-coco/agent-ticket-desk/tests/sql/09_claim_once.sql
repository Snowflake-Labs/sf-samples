-- no ticket is claimed twice; every CLAIMED ticket names its agent
SELECT IFF((SELECT COUNT_IF(status='CLAIMED' AND claimed_by IS NULL) FROM COCO_DEMOS.AGENT_TICKET_DESK.TICKET)=0
 AND (SELECT COUNT(*) FROM (SELECT ticket_id FROM COCO_DEMOS.AGENT_TICKET_DESK.TICKET_EVENT WHERE event_type='TicketClaimed' GROUP BY ticket_id HAVING COUNT(*)>1))=0,'PASS','FAIL') AS result;
