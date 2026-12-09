USE WAREHOUSE COCO_DEMOS_WH;
-- Materialize tickets at the default threshold (TicketOpened + ReportMerged events)
INSERT INTO COCO_DEMOS.AGENT_TICKET_DESK.TICKET (ticket_id, queue, root_report_id, title)
SELECT DENSE_RANK() OVER (ORDER BY m.root_report_id), m.queue, m.root_report_id, LEFT(r.body, 90)
FROM TABLE(COCO_DEMOS.AGENT_TICKET_DESK.MERGE_AT(COCO_DEMOS.AGENT_TICKET_DESK.DEFAULT_THRESHOLD())) m
JOIN COCO_DEMOS.AGENT_TICKET_DESK.AGENT_REPORT r ON r.report_id = m.root_report_id
WHERE m.report_id = m.root_report_id AND NOT EXISTS (SELECT 1 FROM COCO_DEMOS.AGENT_TICKET_DESK.TICKET);
INSERT INTO COCO_DEMOS.AGENT_TICKET_DESK.TICKET_MEMBER (ticket_id, report_id, similarity)
SELECT t.ticket_id, m.report_id, m.similarity
FROM TABLE(COCO_DEMOS.AGENT_TICKET_DESK.MERGE_AT(COCO_DEMOS.AGENT_TICKET_DESK.DEFAULT_THRESHOLD())) m
JOIN COCO_DEMOS.AGENT_TICKET_DESK.TICKET t ON t.root_report_id = m.root_report_id
WHERE NOT EXISTS (SELECT 1 FROM COCO_DEMOS.AGENT_TICKET_DESK.TICKET_MEMBER);
INSERT INTO COCO_DEMOS.AGENT_TICKET_DESK.TICKET_EVENT (event_at, event_type, ticket_id, report_id, agent, detail)
SELECT r.filed_at, IFF(tm.report_id = t.root_report_id, 'TicketOpened', 'ReportMerged'), tm.ticket_id, tm.report_id, r.filed_by_agent,
       'similarity ' || TO_CHAR(ROUND(tm.similarity, 3))
FROM COCO_DEMOS.AGENT_TICKET_DESK.TICKET_MEMBER tm
JOIN COCO_DEMOS.AGENT_TICKET_DESK.TICKET t USING (ticket_id)
JOIN COCO_DEMOS.AGENT_TICKET_DESK.AGENT_REPORT r ON r.report_id = tm.report_id
WHERE NOT EXISTS (SELECT 1 FROM COCO_DEMOS.AGENT_TICKET_DESK.TICKET_EVENT);

-- ClaimNextTicket: one conditional UPDATE; WHERE status = 'OPEN' makes a second claim a no-op
CREATE PROCEDURE IF NOT EXISTS COCO_DEMOS.AGENT_TICKET_DESK.CLAIM_NEXT_TICKET(agent STRING, queue_name STRING)
RETURNS VARIANT LANGUAGE SQL AS
$$
DECLARE tid INT; n INT;
BEGIN
  SELECT MIN(ticket_id) INTO :tid FROM COCO_DEMOS.AGENT_TICKET_DESK.TICKET WHERE status = 'OPEN' AND queue = :queue_name;
  IF (tid IS NULL) THEN RETURN OBJECT_CONSTRUCT('claimed', FALSE, 'reason', 'queue empty'); END IF;
  UPDATE COCO_DEMOS.AGENT_TICKET_DESK.TICKET SET status = 'CLAIMED', claimed_by = :agent, claimed_at = CURRENT_TIMESTAMP()::TIMESTAMP_NTZ
   WHERE ticket_id = :tid AND status = 'OPEN';
  n := SQLROWCOUNT;
  IF (n = 0) THEN RETURN OBJECT_CONSTRUCT('claimed', FALSE, 'reason', 'already claimed', 'ticket_id', tid); END IF;
  INSERT INTO COCO_DEMOS.AGENT_TICKET_DESK.TICKET_EVENT (event_type, ticket_id, agent, detail) VALUES ('TicketClaimed', :tid, :agent, :queue_name);
  RETURN OBJECT_CONSTRUCT('claimed', TRUE, 'ticket_id', tid, 'agent', agent);
END;
$$;
-- Reset only demo claims back to the seed state
CREATE PROCEDURE IF NOT EXISTS COCO_DEMOS.AGENT_TICKET_DESK.RESET_CLAIMS()
RETURNS STRING LANGUAGE SQL AS
$$
BEGIN
  UPDATE COCO_DEMOS.AGENT_TICKET_DESK.TICKET SET status = 'OPEN', claimed_by = NULL, claimed_at = NULL;
  DELETE FROM COCO_DEMOS.AGENT_TICKET_DESK.TICKET_EVENT WHERE event_type = 'TicketClaimed';
  RETURN 'reset';
END;
$$;
