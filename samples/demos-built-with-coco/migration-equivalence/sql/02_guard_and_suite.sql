USE WAREHOUSE COCO_DEMOS_WH;
USE SCHEMA COCO_DEMOS.MIGRATION_EQUIVALENCE;

-- Only a single read-only SELECT/WITH over unqualified demo tables may be executed
CREATE FUNCTION IF NOT EXISTS IS_SAFE_SELECT(q VARCHAR)
RETURNS BOOLEAN AS
$$
  REGEXP_LIKE(TRIM(q, ' \n\r\t'), '^(SELECT|WITH)\\s.*', 'is')
  AND NOT REGEXP_LIKE(q, '.*(;|\\b(INSERT|UPDATE|DELETE|MERGE|DROP|CREATE|ALTER|GRANT|REVOKE|CALL|TRUNCATE|COPY|PUT|GET|EXECUTE|USE|UNDROP)\\b|\\b[A-Za-z_$]+\\.[A-Za-z_$]+\\.[A-Za-z_$]+\\b).*', 'is')
$$;

CREATE TABLE IF NOT EXISTS CONVERSIONS (routine_id VARCHAR, strategy VARCHAR, model VARCHAR, snowflake_sql VARCHAR, converted_at TIMESTAMP_LTZ DEFAULT CURRENT_TIMESTAMP());
CREATE TABLE IF NOT EXISTS EQUIVALENCE_RESULTS (routine_id VARCHAR, strategy VARCHAR, compiles BOOLEAN, ref_rows INT, conv_rows INT, diff_rows INT, equivalent BOOLEAN, error VARCHAR, ms INT, checked_at TIMESTAMP_LTZ DEFAULT CURRENT_TIMESTAMP());
CREATE TABLE IF NOT EXISTS REFERENCE_CHECK (routine_id VARCHAR, ref_rows INT, self_equivalent BOOLEAN);

-- One verdict: run candidate and reference, compare row counts and a symmetric EXCEPT
CREATE PROCEDURE IF NOT EXISTS CHECK_EQUIVALENCE(REF_SQL VARCHAR, CAND_SQL VARCHAR)
RETURNS VARIANT
LANGUAGE SQL
EXECUTE AS CALLER
AS
$$
DECLARE
  ref_n INT; cand_n INT; diff_n INT; rs RESULTSET; t0 TIMESTAMP_LTZ DEFAULT CURRENT_TIMESTAMP();
BEGIN
  USE SCHEMA COCO_DEMOS.MIGRATION_EQUIVALENCE;
  rs := (EXECUTE IMMEDIATE 'SELECT COUNT(*) AS n FROM (' || :REF_SQL || ')');
  FOR r IN rs DO ref_n := r.n; END FOR;
  IF (NOT IS_SAFE_SELECT(:CAND_SQL)) THEN
    RETURN OBJECT_CONSTRUCT('compiles', FALSE, 'ref_rows', :ref_n, 'error', 'blocked by IS_SAFE_SELECT');
  END IF;
  BEGIN
    rs := (EXECUTE IMMEDIATE 'SELECT COUNT(*) AS n FROM (' || :CAND_SQL || ')');
    FOR r IN rs DO cand_n := r.n; END FOR;
  EXCEPTION WHEN OTHER THEN
    RETURN OBJECT_CONSTRUCT('compiles', FALSE, 'ref_rows', :ref_n, 'error', LEFT(SQLERRM, 300));
  END;
  BEGIN
    rs := (EXECUTE IMMEDIATE 'SELECT COUNT(*) AS n FROM ((SELECT * FROM (' || :REF_SQL || ') EXCEPT SELECT * FROM (' || :CAND_SQL || ')) UNION ALL (SELECT * FROM (' || :CAND_SQL || ') EXCEPT SELECT * FROM (' || :REF_SQL || ')))');
    FOR r IN rs DO diff_n := r.n; END FOR;
  EXCEPTION WHEN OTHER THEN
    RETURN OBJECT_CONSTRUCT('compiles', TRUE, 'ref_rows', :ref_n, 'conv_rows', :cand_n, 'equivalent', FALSE, 'error', 'shape mismatch: ' || LEFT(SQLERRM, 250));
  END;
  RETURN OBJECT_CONSTRUCT('compiles', TRUE, 'ref_rows', :ref_n, 'conv_rows', :cand_n, 'diff_rows', :diff_n,
    'equivalent', (:ref_n = :cand_n AND :diff_n = 0), 'ms', DATEDIFF(millisecond, :t0, CURRENT_TIMESTAMP()));
END;
$$;

-- Reference self-check: each reference must run and equal itself
CREATE PROCEDURE IF NOT EXISTS CHECK_REFERENCES()
RETURNS INT LANGUAGE SQL EXECUTE AS CALLER AS
$$
DECLARE v VARIANT; c CURSOR FOR SELECT routine_id, reference_sql FROM LEGACY_ROUTINES; n INT DEFAULT 0;
BEGIN
  USE SCHEMA COCO_DEMOS.MIGRATION_EQUIVALENCE;
  DELETE FROM REFERENCE_CHECK;
  FOR r IN c DO
    LET rid VARCHAR := r.routine_id; LET q VARCHAR := r.reference_sql;
    CALL CHECK_EQUIVALENCE(:q, :q) INTO :v;
    INSERT INTO REFERENCE_CHECK SELECT :rid, :v:ref_rows::INT, :v:equivalent::BOOLEAN;
    n := n + 1;
  END FOR;
  RETURN n;
END;
$$;

-- Run the suite over every stored conversion
CREATE PROCEDURE IF NOT EXISTS RUN_EQUIVALENCE_SUITE()
RETURNS INT LANGUAGE SQL EXECUTE AS CALLER AS
$$
DECLARE v VARIANT; n INT DEFAULT 0;
  c CURSOR FOR SELECT k.routine_id, k.strategy, k.snowflake_sql, l.reference_sql FROM CONVERSIONS k JOIN LEGACY_ROUTINES l USING (routine_id);
BEGIN
  USE SCHEMA COCO_DEMOS.MIGRATION_EQUIVALENCE;
  DELETE FROM EQUIVALENCE_RESULTS;
  FOR r IN c DO
    LET rid VARCHAR := r.routine_id; LET st VARCHAR := r.strategy; LET q VARCHAR := r.snowflake_sql; LET ref VARCHAR := r.reference_sql;
    CALL CHECK_EQUIVALENCE(:ref, :q) INTO :v;
    INSERT INTO EQUIVALENCE_RESULTS (routine_id, strategy, compiles, ref_rows, conv_rows, diff_rows, equivalent, error, ms)
      SELECT :rid, :st, :v:compiles::BOOLEAN, :v:ref_rows::INT, :v:conv_rows::INT, :v:diff_rows::INT, COALESCE(:v:equivalent::BOOLEAN, FALSE), :v:error::VARCHAR, :v:ms::INT;
    n := n + 1;
  END FOR;
  RETURN n;
END;
$$;

CREATE DYNAMIC TABLE IF NOT EXISTS SCOREBOARD TARGET_LAG = '1 minute' WAREHOUSE = COCO_DEMOS_WH AS
SELECT e.strategy, COUNT(*) AS converted, COUNT_IF(e.compiles) AS compiles, COUNT_IF(e.equivalent) AS equivalent,
  COUNT_IF(e.equivalent AND l.trap <> 'none') AS traps_caught_ok, COUNT_IF(l.trap <> 'none') AS traps,
  COUNT_IF(e.compiles AND NOT e.equivalent) AS silent_wrong
FROM EQUIVALENCE_RESULTS e JOIN LEGACY_ROUTINES l USING (routine_id)
GROUP BY e.strategy;
