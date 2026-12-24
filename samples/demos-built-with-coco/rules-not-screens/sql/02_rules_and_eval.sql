-- 02: business rules as a semantic view, guard, eval procedures, scoreboard
USE SCHEMA COCO_DEMOS.RULES_NOT_SCREENS;

INSERT INTO ANSWER_KEY
SELECT 1, (SELECT SUM(gross_amount-discount_amount) FROM ORDERS WHERE status='COMPLETE' AND NOT is_test_account) UNION ALL
SELECT 2, (SELECT SUM(gross_amount-discount_amount) FROM ORDERS WHERE status='COMPLETE' AND NOT is_test_account AND billing_region='EMEA') UNION ALL
SELECT 3, (SELECT COUNT(DISTINCT customer_id) FROM ORDERS WHERE status='COMPLETE' AND NOT is_test_account AND order_date >= DATEADD(day,-90,'2026-12-01'::DATE)) UNION ALL
SELECT 4, (SELECT COUNT(*) FROM ORDERS WHERE status IN ('COMPLETE','REFUNDED') AND NOT is_test_account AND billing_region='NA') UNION ALL
SELECT 5, (SELECT SUM(IFF(status='COMPLETE',gross_amount-discount_amount,0))/NULLIF(COUNT_IF(status='COMPLETE'),0) FROM ORDERS WHERE NOT is_test_account) UNION ALL
SELECT 6, (SELECT COUNT_IF(status='REFUNDED')/NULLIF(COUNT_IF(status IN ('COMPLETE','REFUNDED')),0) FROM ORDERS WHERE NOT is_test_account) UNION ALL
SELECT 7, (SELECT SUM(gross_amount-discount_amount) FROM ORDERS WHERE status='COMPLETE' AND NOT is_test_account AND channel='ONLINE') UNION ALL
SELECT 8, (SELECT SUM(gross_amount-discount_amount) FROM ORDERS WHERE status='COMPLETE' AND NOT is_test_account AND billing_region='APJ' AND order_date >= DATEADD(day,-90,'2026-12-01'::DATE));

CREATE SEMANTIC VIEW IF NOT EXISTS REVENUE_RULES
  TABLES (orders AS COCO_DEMOS.RULES_NOT_SCREENS.ORDERS PRIMARY KEY (order_id)
          COMMENT = 'Lumen Outfitters orders. As-of date is 2026-12-01.')
  FACTS (
    orders.net_amount AS IFF(status='COMPLETE' AND NOT is_test_account, gross_amount - discount_amount, NULL)
      COMMENT = 'Net revenue of one order: gross minus discount, COMPLETE orders only, test accounts excluded.'
  )
  DIMENSIONS (
    orders.region AS billing_region COMMENT = 'Region of the order. Always the BILLING region (NA, EMEA, APJ), never shipping.',
    orders.channel AS channel COMMENT = 'Sales channel: ONLINE or STORE.',
    orders.order_date AS order_date COMMENT = 'Order date.',
    orders.in_last_90_days AS order_date >= DATEADD(day,-90,'2026-12-01'::DATE) COMMENT = 'TRUE when the order is in the 90 days before the as-of date 2026-12-01.'
  )
  METRICS (
    orders.net_revenue AS SUM(net_amount)
      COMMENT = 'Net revenue: gross minus discount on COMPLETE orders, excluding test accounts. Refunded and cancelled orders are not revenue.',
    orders.order_count AS COUNT_IF(status IN ('COMPLETE','REFUNDED') AND NOT is_test_account)
      COMMENT = 'Counted orders: COMPLETE or REFUNDED, real accounts only. Cancelled orders and test accounts never count.',
    orders.active_customers AS COUNT(DISTINCT IFF(status='COMPLETE' AND NOT is_test_account AND order_date >= DATEADD(day,-90,'2026-12-01'::DATE), customer_id, NULL))
      COMMENT = 'Active customers: real customers with a COMPLETE order in the last 90 days.',
    orders.average_order_value AS SUM(net_amount) / NULLIF(COUNT_IF(status='COMPLETE' AND NOT is_test_account),0)
      COMMENT = 'Average order value: net revenue divided by COMPLETE orders from real accounts.',
    orders.refund_rate AS COUNT_IF(status='REFUNDED' AND NOT is_test_account) / NULLIF(COUNT_IF(status IN ('COMPLETE','REFUNDED') AND NOT is_test_account),0)
      COMMENT = 'Refund rate: refunded orders divided by counted orders (a fraction between 0 and 1).'
  )
  COMMENT = 'Lumen Outfitters revenue rules: the governed definitions behind every revenue question.';

-- Only a single read-only SELECT/WITH may run (TRIM strips newlines too: Snowflake TRIM defaults to spaces only).
CREATE FUNCTION IF NOT EXISTS IS_SAFE_SELECT(q STRING) RETURNS BOOLEAN AS
$$
  REGEXP_LIKE(TRIM(q, ' '||CHR(10)||CHR(13)||CHR(9)), '(SELECT|WITH)[[:space:]].*', 'is')
  AND NOT REGEXP_LIKE(q, '(.*[^A-Za-z_])?(INSERT|UPDATE|DELETE|MERGE|DROP|CREATE|ALTER|TRUNCATE|GRANT|REVOKE|CALL|COPY|PUT|USE)([^A-Za-z_].*)?', 'is')
  AND POSITION(';' IN RTRIM(TRIM(q, ' '||CHR(10)||CHR(13)||CHR(9)), ';')) = 0
$$;

CREATE TABLE IF NOT EXISTS ATTEMPTS (
  run_id STRING, arm STRING, question_id NUMBER, question STRING, generated_sql STRING,
  result FLOAT, expected FLOAT, verdict STRING, error STRING, ms NUMBER,
  created_at TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP());

-- One question, one arm: the model writes SQL, the guard checks it, Snowflake runs it.
CREATE PROCEDURE IF NOT EXISTS ASK(ARM STRING, QUESTION STRING)
RETURNS VARIANT LANGUAGE SQL EXECUTE AS OWNER AS
$$
DECLARE
  ctx STRING; prompt STRING; q STRING; val FLOAT; err STRING DEFAULT NULL; t0 TIMESTAMP_LTZ;
BEGIN
  t0 := CURRENT_TIMESTAMP();
  IF (ARM = 'SEMANTIC_VIEW') THEN
    DESCRIBE SEMANTIC VIEW COCO_DEMOS.RULES_NOT_SCREENS.REVENUE_RULES;
    SELECT LISTAGG("object_kind" || ' ' || "object_name" || ': ' || "property_value", '\n')
      INTO :ctx FROM TABLE(RESULT_SCAN(LAST_QUERY_ID())) WHERE "property" = 'COMMENT';
    prompt := 'You write Snowflake SQL. Query ONLY the semantic view COCO_DEMOS.RULES_NOT_SCREENS.REVENUE_RULES with standard SQL, e.g. SELECT AGG(net_revenue) FROM COCO_DEMOS.RULES_NOT_SCREENS.REVENUE_RULES WHERE region = ''EMEA''. Metrics must be wrapped in AGG(). Dimensions can be used in WHERE. Definitions:\n' || ctx;
  ELSE
    prompt := 'You write Snowflake SQL. Table COCO_DEMOS.RULES_NOT_SCREENS.ORDERS has columns: order_id NUMBER, customer_id NUMBER, order_date DATE, billing_region STRING, shipping_region STRING, channel STRING (ONLINE/STORE), gross_amount NUMBER, discount_amount NUMBER, status STRING (COMPLETE/REFUNDED/CANCELLED), is_test_account BOOLEAN. Regions are NA, EMEA, APJ. Today is 2026-12-01.';
  END IF;
  prompt := prompt || '\nQuestion: ' || QUESTION || '\nReturn exactly one SELECT statement that returns a single number in one row. No explanation, no markdown.';
  q := AI_COMPLETE('claude-haiku-4-5', :prompt, {'temperature': 0, 'max_tokens': 400});
  q := TRIM(REGEXP_REPLACE(REGEXP_REPLACE(q, '```(sql)?', ''), ';\\s*$', ''));
  IF (NOT IS_SAFE_SELECT(q)) THEN
    RETURN OBJECT_CONSTRUCT('sql', q, 'result', NULL, 'error', 'blocked by guard', 'ms', DATEDIFF('ms', t0, CURRENT_TIMESTAMP()));
  END IF;
  BEGIN
    EXECUTE IMMEDIATE :q;
    SELECT $1::FLOAT INTO :val FROM TABLE(RESULT_SCAN(LAST_QUERY_ID())) LIMIT 1;
  EXCEPTION WHEN OTHER THEN
    err := SQLERRM;
  END;
  RETURN OBJECT_CONSTRUCT('sql', q, 'result', val, 'error', err, 'ms', DATEDIFF('ms', t0, CURRENT_TIMESTAMP()));
END;
$$;

-- All 8 questions for one arm, graded in plain SQL against the answer key.
CREATE PROCEDURE IF NOT EXISTS RUN_EVAL(ARM STRING)
RETURNS VARIANT LANGUAGE SQL EXECUTE AS OWNER AS
$$
DECLARE
  rid STRING DEFAULT UUID_STRING(); r VARIANT;
  c CURSOR FOR SELECT question_id, question FROM BUSINESS_QUESTIONS ORDER BY question_id;
BEGIN
  IF (ARM NOT IN ('RAW_TABLE','SEMANTIC_VIEW')) THEN RETURN OBJECT_CONSTRUCT('error','unknown arm'); END IF;
  FOR rec IN c DO
    LET qid NUMBER := rec.question_id; LET qtext STRING := rec.question;
    CALL ASK(:ARM, :qtext) INTO :r;
    INSERT INTO ATTEMPTS (run_id, arm, question_id, question, generated_sql, result, expected, verdict, error, ms)
    SELECT :rid, :ARM, :qid, :qtext, :r:sql::STRING, :r:result::FLOAT, k.answer,
      CASE WHEN :r:error IS NOT NULL AND NOT IS_NULL_VALUE(:r:error) THEN 'ERROR'
           WHEN ABS(:r:result::FLOAT - k.answer) <= GREATEST(0.01, ABS(k.answer)*0.0005) THEN 'PASS' ELSE 'WRONG' END,
      :r:error::STRING, :r:ms::NUMBER
    FROM ANSWER_KEY k WHERE k.question_id = :qid;
  END FOR;
  RETURN (SELECT OBJECT_CONSTRUCT('run_id', :rid, 'pass', COUNT_IF(verdict='PASS'), 'total', COUNT(*)) FROM ATTEMPTS WHERE run_id = :rid);
END;
$$;

CREATE VIEW IF NOT EXISTS LATEST_ATTEMPTS AS
SELECT a.* FROM ATTEMPTS a
QUALIFY run_id = FIRST_VALUE(run_id) OVER (PARTITION BY arm ORDER BY created_at DESC);

CREATE DYNAMIC TABLE IF NOT EXISTS SCOREBOARD TARGET_LAG = '1 minute' WAREHOUSE = COCO_DEMOS_WH AS
SELECT arm, COUNT_IF(verdict='PASS') AS passed, COUNT(*) AS total, ROUND(AVG(ms)) AS avg_ms, MAX(created_at) AS last_run_at
FROM LATEST_ATTEMPTS GROUP BY arm;
