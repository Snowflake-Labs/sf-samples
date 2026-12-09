USE WAREHOUSE COCO_DEMOS_WH;
CREATE DYNAMIC TABLE IF NOT EXISTS COCO_DEMOS.AGENT_TICKET_DESK.TICKET_BOARD
  TARGET_LAG = '1 minute' WAREHOUSE = COCO_DEMOS_WH AS
SELECT t.queue, COUNT(DISTINCT t.ticket_id) AS tickets, COUNT(tm.report_id) AS reports,
       COUNT(DISTINCT IFF(t.status = 'OPEN', t.ticket_id, NULL)) AS open_tickets,
       COUNT(DISTINCT IFF(t.status = 'CLAIMED', t.ticket_id, NULL)) AS claimed_tickets,
       COUNT(tm.report_id) - COUNT(DISTINCT t.ticket_id) AS repeat_work_avoided
FROM COCO_DEMOS.AGENT_TICKET_DESK.TICKET t
JOIN COCO_DEMOS.AGENT_TICKET_DESK.TICKET_MEMBER tm USING (ticket_id)
GROUP BY t.queue;
