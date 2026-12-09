USE SCHEMA COCO_DEMOS.TRACE_OUTCOMES;
-- One row per run: deterministic trace features (the span patterns)
CREATE OR REPLACE VIEW RUN_SHAPE AS
SELECT r.run_id, r.ticket_id,
  BOOLOR_AGG(s.name = 'refund_api' AND s.status = 'ok') AND NOT BOOLOR_AGG(s.name = 'lookup_order') AS refund_without_lookup,
  COUNT_IF(s.status = 'error') >= 2 AS tool_retries_2plus,
  SUM(s.latency_ms) > 6000 AS slow_run,
  BOOLOR_AGG(s.name = 'kb_search') AS used_kb_search,
  BOOLOR_AGG(s.name = 'handoff_human') AS handed_off,
  COUNT(*) AS spans, SUM(s.latency_ms) AS total_ms
FROM AGENT_RUN r JOIN TRACE_SPAN s USING (run_id) GROUP BY r.run_id, r.ticket_id;

INSERT INTO SPAN_PATTERN SELECT * FROM VALUES
 ('REFUND_WITHOUT_LOOKUP','Refund issued before any order lookup','refund_without_lookup'),
 ('TOOL_RETRIES_2PLUS','2+ failed tool calls (retries)','tool_retries_2plus'),
 ('SLOW_RUN','Run took longer than 6 s','slow_run'),
 ('USED_KB_SEARCH','Answered with help-article search','used_kb_search'),
 ('HANDED_OFF','Handed off to a human','handed_off')
WHERE (SELECT COUNT(*) FROM SPAN_PATTERN) = 0;

-- The scoreboard: per span pattern, reopen rate with vs without it. Kept current as new runs land.
CREATE OR REPLACE DYNAMIC TABLE PATTERN_OUTCOME TARGET_LAG = '1 minute' WAREHOUSE = COCO_DEMOS_WH AS
WITH j AS (SELECT s.*, o.reopened_7d, o.csat FROM RUN_SHAPE s JOIN TICKET_OUTCOME o USING (ticket_id)),
f AS (
SELECT 'REFUND_WITHOUT_LOOKUP' AS pattern_id, refund_without_lookup AS matched, reopened_7d, csat FROM j
  UNION ALL SELECT 'TOOL_RETRIES_2PLUS' AS pattern_id, tool_retries_2plus AS matched, reopened_7d, csat FROM j
  UNION ALL SELECT 'SLOW_RUN' AS pattern_id, slow_run AS matched, reopened_7d, csat FROM j
  UNION ALL SELECT 'USED_KB_SEARCH' AS pattern_id, used_kb_search AS matched, reopened_7d, csat FROM j
  UNION ALL SELECT 'HANDED_OFF' AS pattern_id, handed_off AS matched, reopened_7d, csat FROM j
)
SELECT pattern_id,
  COUNT_IF(matched) AS matched_runs, COUNT_IF(NOT matched) AS other_runs,
  COUNT_IF(matched AND reopened_7d) AS matched_reopened, COUNT_IF(NOT matched AND reopened_7d) AS other_reopened,
  ROUND(DIV0(COUNT_IF(matched AND reopened_7d), COUNT_IF(matched)), 3) AS reopen_rate_matched,
  ROUND(DIV0(COUNT_IF(NOT matched AND reopened_7d), COUNT_IF(NOT matched)), 3) AS reopen_rate_other,
  ROUND(reopen_rate_matched - reopen_rate_other, 3) AS lift,
  ROUND(AVG(IFF(matched, csat, NULL)), 2) AS csat_matched, ROUND(AVG(IFF(NOT matched, csat, NULL)), 2) AS csat_other
FROM f GROUP BY pattern_id;
