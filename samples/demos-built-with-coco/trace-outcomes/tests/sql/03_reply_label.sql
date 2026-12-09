-- PASS: every seeded run has exactly one AI_CLASSIFY label from the allowed set
SELECT IFF(
  (SELECT COUNT(*) FROM COCO_DEMOS.TRACE_OUTCOMES.REPLY_LABEL) = (SELECT COUNT(*) FROM COCO_DEMOS.TRACE_OUTCOMES.AGENT_RUN WHERE run_id <= 120)
  AND (SELECT COUNT(*) FROM COCO_DEMOS.TRACE_OUTCOMES.REPLY_LABEL WHERE label NOT IN ('resolved with refund','answered from help article','escalated to human','asked customer for info')) = 0
  AND (SELECT COUNT(*) - COUNT(DISTINCT run_id) FROM COCO_DEMOS.TRACE_OUTCOMES.REPLY_LABEL) = 0,
  'PASS', 'FAIL') AS result;
