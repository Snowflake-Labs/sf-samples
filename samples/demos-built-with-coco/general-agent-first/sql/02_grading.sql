-- Grading, the promotion rule, and the plain-SQL bespoke step for MATH.
USE SCHEMA COCO_DEMOS.GENERAL_AGENT_FIRST;

-- Normalize a free-text answer to the vertical's answer shape (deterministic, no model).
CREATE FUNCTION IF NOT EXISTS NORMALIZE_ANSWER(vertical STRING, answer STRING)
RETURNS STRING AS $$
  CASE
    WHEN answer IS NULL THEN NULL
    WHEN vertical IN ('EXTRACT','MATH') THEN
      TO_VARCHAR(TRY_TO_NUMBER(REPLACE(REGEXP_SUBSTR(REPLACE(answer, ',', ''), '-?[0-9]+(\\.[0-9]+)?'), ',', ''), 12, 2))
    WHEN vertical = 'POLICY' THEN
      CASE WHEN REGEXP_LIKE(LOWER(TRIM(answer)), '^(yes|true).*', 's') THEN 'yes'
           WHEN REGEXP_LIKE(LOWER(TRIM(answer)), '^(no|false).*', 's') THEN 'no' ELSE LOWER(TRIM(answer)) END
    ELSE LOWER(TRIM(REGEXP_REPLACE(answer, '[^A-Za-z]', '')))
  END
$$;

-- Bespoke step for MATH: exact arithmetic in SQL, rounding at the two points the rule names.
CREATE FUNCTION IF NOT EXISTS ORDER_TOTAL(order_json VARIANT)
RETURNS NUMBER(12,2) AS $$
  ROUND(ROUND(REDUCE(order_json:lines::ARRAY, 0::NUMBER(14,4), (acc, l) -> acc + l[0]::NUMBER(12,4) * l[1]::NUMBER(12,4))
              * (1 - order_json:discount::NUMBER(8,5)), 2) * (1 + order_json:tax::NUMBER(8,5)), 2)
$$;

-- Promotion rule: bespoke replaces general only when it is right on at least min_gain more items.
CREATE FUNCTION IF NOT EXISTS PROMOTION_VERDICT(general_correct INT, bespoke_correct INT, min_gain INT)
RETURNS STRING AS $$
  IFF(bespoke_correct - general_correct >= GREATEST(min_gain, 1), 'PROMOTE_BESPOKE', 'KEEP_GENERAL')
$$;

CREATE VIEW IF NOT EXISTS GRADED_ATTEMPT AS
SELECT a.run_id, a.item_id, w.vertical, a.strategy, a.answer, w.gold_answer,
       NORMALIZE_ANSWER(w.vertical, a.answer) AS normalized_answer,
       COALESCE(NORMALIZE_ANSWER(w.vertical, a.answer) = w.gold_answer, FALSE) AS is_correct,
       a.model_calls, a.batch_ms
FROM ATTEMPT a JOIN WORK_ITEM w USING (item_id);
