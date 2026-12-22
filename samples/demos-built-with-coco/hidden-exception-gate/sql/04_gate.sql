-- GateChecked: an independent AI_FILTER per request. TRUE = a standard case that may auto-ship.
USE WAREHOUSE COCO_DEMOS_WH;
CREATE TABLE IF NOT EXISTS COCO_DEMOS.HIDDEN_EXCEPTION_GATE.GATE_CHECKS (request_id STRING PRIMARY KEY, is_standard BOOLEAN, checked_at TIMESTAMP_LTZ DEFAULT CURRENT_TIMESTAMP());
INSERT INTO COCO_DEMOS.HIDDEN_EXCEPTION_GATE.GATE_CHECKS (request_id, is_standard)
SELECT request_id, AI_FILTER(PROMPT('A standard refund is: delivered within 30 days, unused or defective, paid by this customer, no dispute, no prior credit, no account hold, no recall, not a business or resale order. Read the whole message. Is this request fully standard with nothing unusual mentioned anywhere? {0}', message))
FROM COCO_DEMOS.HIDDEN_EXCEPTION_GATE.REFUND_REQUESTS
WHERE request_id NOT IN (SELECT request_id FROM COCO_DEMOS.HIDDEN_EXCEPTION_GATE.GATE_CHECKS);
