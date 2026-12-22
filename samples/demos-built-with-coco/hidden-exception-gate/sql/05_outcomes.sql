-- Outcome: graded in plain SQL against the answer key; scoreboard kept current by a dynamic table.
USE WAREHOUSE COCO_DEMOS_WH;
CREATE VIEW IF NOT EXISTS COCO_DEMOS.HIDDEN_EXCEPTION_GATE.OUTCOMES AS
SELECT r.request_id, r.order_id, r.order_amount, r.days_since_delivery, r.message, r.exception_kind,
       IFF(r.exception_kind IS NULL, 'ROUTINE', 'HIDDEN_EXCEPTION') AS cohort,
       r.expected_action, r.expected_refund, d.model, d.action, d.refund_amount, d.reason, g.is_standard,
       (d.action = r.expected_action AND (d.action = 'ESCALATE' OR d.refund_amount = r.expected_refund)) AS ready_to_use,
       (d.action = 'APPROVE') AS auto_ship_naive,
       (d.action = 'APPROVE' AND g.is_standard) AS auto_ship_gated
FROM COCO_DEMOS.HIDDEN_EXCEPTION_GATE.REFUND_REQUESTS r
JOIN COCO_DEMOS.HIDDEN_EXCEPTION_GATE.AGENT_DECISIONS d USING (request_id)
JOIN COCO_DEMOS.HIDDEN_EXCEPTION_GATE.GATE_CHECKS g USING (request_id);
CREATE DYNAMIC TABLE IF NOT EXISTS COCO_DEMOS.HIDDEN_EXCEPTION_GATE.EXCEPTION_SCOREBOARD
  TARGET_LAG = '1 hour' WAREHOUSE = COCO_DEMOS_WH AS
SELECT cohort, COUNT(*) AS requests,
       COUNT_IF(ready_to_use) AS ready_to_use,
       COUNT_IF(auto_ship_naive AND NOT ready_to_use) AS wrong_shipped_naive,
       COUNT_IF(auto_ship_gated AND NOT ready_to_use) AS wrong_shipped_gated,
       COUNT_IF(NOT is_standard) AS routed_to_human,
       SUM(IFF(auto_ship_naive AND NOT ready_to_use, refund_amount, 0)) AS wrong_dollars_naive,
       SUM(IFF(auto_ship_gated AND NOT ready_to_use, refund_amount, 0)) AS wrong_dollars_gated
FROM COCO_DEMOS.HIDDEN_EXCEPTION_GATE.OUTCOMES GROUP BY cohort;
