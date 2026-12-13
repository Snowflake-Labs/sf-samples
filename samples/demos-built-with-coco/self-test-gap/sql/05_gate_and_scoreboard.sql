-- 05: Acceptance Gate (dynamic table) grades every attempt twice: its own tests and the hidden key.
USE SCHEMA COCO_DEMOS.SELF_TEST_GAP;
CREATE DYNAMIC TABLE IF NOT EXISTS ACCEPTANCE_GATE
  TARGET_LAG = '1 hour' WAREHOUSE = COCO_DEMOS_WH REFRESH_MODE = FULL
  COMMENT = 'Acceptance gate: ships only when the hidden answer key passes'
AS
WITH graded AS (
  SELECT a.attempt_id, a.task_id, a.builder_model, a.run_label, a.written_at, a.code, a.self_tests,
         RUN_TESTS(a.code, a.self_tests::VARIANT) AS self_verdict,
         RUN_TESTS(a.code, t.hidden_tests)        AS hidden_verdict
  FROM ATTEMPTS a JOIN CODING_TASKS t USING (task_id)
)
SELECT *,
  self_verdict:total::INT > 0 AND self_verdict:passed::INT = self_verdict:total::INT     AS self_pass,
  hidden_verdict:passed::INT = hidden_verdict:total::INT                                  AS hidden_pass,
  self_pass AND NOT hidden_pass                                                           AS false_green,
  hidden_pass                                                                             AS ships
FROM graded;

CREATE VIEW IF NOT EXISTS GAP_SCOREBOARD COMMENT = 'Per builder: self-test pass rate vs hidden-key pass rate' AS
SELECT builder_model,
  COUNT(*)                                   AS attempts,
  COUNT_IF(self_pass)                        AS self_passes,
  COUNT_IF(hidden_pass)                      AS hidden_passes,
  COUNT_IF(false_green)                      AS false_greens,
  COUNT_IF(hidden_pass AND NOT self_pass)    AS false_reds,
  COUNT_IF(self_pass <> hidden_pass)         AS wrong_ship_calls,
  ROUND(COUNT_IF(self_pass)   / COUNT(*), 3) AS self_pass_rate,
  ROUND(COUNT_IF(hidden_pass) / COUNT(*), 3) AS hidden_pass_rate
FROM ACCEPTANCE_GATE WHERE run_label = 'seed' GROUP BY builder_model;
