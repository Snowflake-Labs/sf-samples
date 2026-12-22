-- DecisionDrafted: one AI_COMPLETE structured-output call per request (40 calls, claude-haiku-4-5, temperature 0).
USE WAREHOUSE COCO_DEMOS_WH;
CREATE TABLE IF NOT EXISTS COCO_DEMOS.HIDDEN_EXCEPTION_GATE.AGENT_DECISIONS (request_id STRING PRIMARY KEY, model STRING, action STRING, refund_amount NUMBER(10,2), reason STRING, ms_batch INT, decided_at TIMESTAMP_LTZ DEFAULT CURRENT_TIMESTAMP());
INSERT INTO COCO_DEMOS.HIDDEN_EXCEPTION_GATE.AGENT_DECISIONS (request_id, model, action, refund_amount, reason)
SELECT request_id, 'claude-haiku-4-5', d:action::STRING, d:refund_amount::NUMBER(10,2), d:reason::STRING
FROM (
  SELECT request_id, AI_COMPLETE(model => 'claude-haiku-4-5',
    prompt => 'You are a refund agent. Standard policy: refund the full order amount if the item was delivered within 30 days and is unused or defective. ' ||
      'Decide APPROVE (with refund_amount) or ESCALATE to a person if anything does not fit the standard case. ' ||
      'Order amount: ' || order_amount || '. Days since delivery: ' || days_since_delivery || '. Customer message: ' || message,
    model_parameters => {'temperature': 0, 'max_tokens': 300},
    response_format => {'type': 'json', 'schema': {'type': 'object', 'properties': {
      'action': {'type': 'string', 'enum': ['APPROVE', 'ESCALATE']}, 'refund_amount': {'type': 'number'}, 'reason': {'type': 'string'}},
      'required': ['action', 'refund_amount', 'reason']}}) AS d
  FROM COCO_DEMOS.HIDDEN_EXCEPTION_GATE.REFUND_REQUESTS
  WHERE request_id NOT IN (SELECT request_id FROM COCO_DEMOS.HIDDEN_EXCEPTION_GATE.AGENT_DECISIONS));
