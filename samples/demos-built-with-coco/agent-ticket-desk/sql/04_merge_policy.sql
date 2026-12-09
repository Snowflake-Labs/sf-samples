USE WAREHOUSE COCO_DEMOS_WH;
CREATE FUNCTION IF NOT EXISTS COCO_DEMOS.AGENT_TICKET_DESK.DEFAULT_THRESHOLD() RETURNS FLOAT AS '0.60::FLOAT';
-- Pairwise similarity of report fingerprints in the same queue: plain vector math, no model calls
CREATE VIEW IF NOT EXISTS COCO_DEMOS.AGENT_TICKET_DESK.REPORT_PAIR AS
SELECT a.report_id AS report_id, b.report_id AS earlier_report_id, ta.queue,
       VECTOR_COSINE_SIMILARITY(a.vec, b.vec) AS similarity
FROM COCO_DEMOS.AGENT_TICKET_DESK.REPORT_FINGERPRINT a
JOIN COCO_DEMOS.AGENT_TICKET_DESK.REPORT_FINGERPRINT b ON b.report_id <= a.report_id
JOIN COCO_DEMOS.AGENT_TICKET_DESK.REPORT_TRIAGE ta ON ta.report_id = a.report_id
JOIN COCO_DEMOS.AGENT_TICKET_DESK.REPORT_TRIAGE tb ON tb.report_id = b.report_id AND tb.queue = ta.queue;
-- MergePolicy: a report joins the earliest report in its queue within the threshold (itself if none)
CREATE FUNCTION IF NOT EXISTS COCO_DEMOS.AGENT_TICKET_DESK.MERGE_AT(threshold FLOAT)
RETURNS TABLE (report_id INT, root_report_id INT, queue STRING, similarity FLOAT) AS
$$
  SELECT report_id, earlier_report_id, queue, similarity FROM COCO_DEMOS.AGENT_TICKET_DESK.REPORT_PAIR
  WHERE similarity >= LEAST(threshold, 0.999999) OR earlier_report_id = report_id
  QUALIFY ROW_NUMBER() OVER (PARTITION BY report_id ORDER BY earlier_report_id) = 1
$$;
CREATE FUNCTION IF NOT EXISTS COCO_DEMOS.AGENT_TICKET_DESK.MERGE_QUALITY_AT(threshold FLOAT)
RETURNS TABLE (reports INT, tickets INT, mixed_tickets INT, split_issues INT, repeat_work_avoided INT) AS
$$
  WITH m AS (SELECT m.root_report_id, r.true_issue FROM TABLE(COCO_DEMOS.AGENT_TICKET_DESK.MERGE_AT(threshold)) m
             JOIN COCO_DEMOS.AGENT_TICKET_DESK.AGENT_REPORT r ON r.report_id = m.report_id),
  t AS (SELECT root_report_id, COUNT(DISTINCT true_issue) AS issues FROM m GROUP BY 1),
  i AS (SELECT true_issue, COUNT(DISTINCT root_report_id) AS roots FROM m GROUP BY 1)
  SELECT (SELECT COUNT(*) FROM m)::INT, (SELECT COUNT(*) FROM t)::INT, (SELECT COUNT_IF(issues > 1) FROM t)::INT,
         (SELECT SUM(roots - 1) FROM i)::INT, ((SELECT COUNT(*) FROM m) - (SELECT COUNT(*) FROM t))::INT
$$;
