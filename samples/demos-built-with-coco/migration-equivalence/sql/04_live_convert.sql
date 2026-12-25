USE WAREHOUSE COCO_DEMOS_WH;
USE SCHEMA COCO_DEMOS.MIGRATION_EQUIVALENCE;

-- Live: convert one routine with one strategy (1 AI_COMPLETE call), check it, return the verdict. Writes nothing.
CREATE PROCEDURE IF NOT EXISTS CONVERT_AND_CHECK(ROUTINE VARCHAR, STRATEGY VARCHAR)
RETURNS VARIANT LANGUAGE SQL EXECUTE AS CALLER AS
$$
DECLARE q VARCHAR; ref VARCHAR; tsql VARCHAR; instr VARCHAR; v VARIANT; t0 TIMESTAMP_LTZ DEFAULT CURRENT_TIMESTAMP(); ai_ms INT;
BEGIN
  USE SCHEMA COCO_DEMOS.MIGRATION_EQUIVALENCE;
  SELECT tsql, reference_sql INTO :tsql, :ref FROM LEGACY_ROUTINES WHERE routine_id = :ROUTINE;
  IF (tsql IS NULL) THEN RETURN OBJECT_CONSTRUCT('error', 'unknown routine'); END IF;
  instr := IFF(:STRATEGY = 'SEMANTICS',
    'Translate this SQL Server (T-SQL) query to Snowflake SQL so it returns exactly the same rows and values as it did on SQL Server with default settings (case-insensitive, accent-sensitive collation; ANSI_PADDING trailing-space rules; integer arithmetic rules; CAST and AVG behavior on integers; SET DATEFIRST 7, us_english). Account for every behavior difference between the two engines.',
    'Translate this SQL Server (T-SQL) query to Snowflake SQL.');
  SELECT AI_COMPLETE(
      model => 'claude-haiku-5-5',
      prompt => :instr || '\nTables: orders(order_id, customer_id, order_date, status, qty INT, unit_price NUMBER(10,2), discount, sku), customers(customer_id, first_name, middle_name, last_name, region, code). Use these unqualified table names. Return one SELECT statement, no semicolon, no comments.\n\nSQL Server query:\n' || :tsql,
      model_parameters => {'temperature': 0, 'max_tokens': 4096},
      response_format => TYPE OBJECT(snowflake_sql STRING)):snowflake_sql::VARCHAR INTO :q;
  ai_ms := DATEDIFF(millisecond, :t0, CURRENT_TIMESTAMP());
  CALL CHECK_EQUIVALENCE(:ref, :q) INTO :v;
  RETURN OBJECT_INSERT(OBJECT_INSERT(OBJECT_INSERT(:v, 'sql', :q), 'ai_ms', :ai_ms), 'total_ms', DATEDIFF(millisecond, :t0, CURRENT_TIMESTAMP()));
END;
$$;

-- App read model: one row per routine with AIM's conversion, both AI prompts' conversions, verdicts and AIM's EWIs
CREATE TABLE IF NOT EXISTS AIM_EWIS (routine_id VARCHAR, code VARCHAR, message VARCHAR);
CREATE OR REPLACE VIEW ROUTINE_VERDICTS AS
SELECT l.routine_id, l.purpose, l.trap, l.tsql, l.reference_sql,
  MAX(IFF(c.strategy='AIM', c.snowflake_sql, NULL)) AS aim_sql,
  BOOLOR_AGG(IFF(e.strategy='AIM', e.compiles, FALSE)) AS aim_compiles,
  BOOLOR_AGG(IFF(e.strategy='AIM', e.equivalent, FALSE)) AS aim_equivalent,
  MAX(IFF(e.strategy='AIM', e.diff_rows, NULL)) AS aim_diff_rows,
  MAX(IFF(e.strategy='AIM', e.error, NULL)) AS aim_error,
  MAX(IFF(c.strategy='LITERAL', c.snowflake_sql, NULL)) AS literal_sql,
  BOOLOR_AGG(IFF(e.strategy='LITERAL', e.compiles, FALSE)) AS literal_compiles,
  BOOLOR_AGG(IFF(e.strategy='LITERAL', e.equivalent, FALSE)) AS literal_equivalent,
  MAX(IFF(e.strategy='LITERAL', e.diff_rows, NULL)) AS literal_diff_rows,
  MAX(IFF(e.strategy='LITERAL', e.error, NULL)) AS literal_error,
  MAX(IFF(c.strategy='SEMANTICS', c.snowflake_sql, NULL)) AS semantics_sql,
  BOOLOR_AGG(IFF(e.strategy='SEMANTICS', e.compiles, FALSE)) AS semantics_compiles,
  BOOLOR_AGG(IFF(e.strategy='SEMANTICS', e.equivalent, FALSE)) AS semantics_equivalent,
  MAX(IFF(e.strategy='SEMANTICS', e.diff_rows, NULL)) AS semantics_diff_rows,
  MAX(IFF(e.strategy='SEMANTICS', e.error, NULL)) AS semantics_error,
  MAX(w.aim_ewis) AS aim_ewis
FROM LEGACY_ROUTINES l
LEFT JOIN CONVERSIONS c ON c.routine_id = l.routine_id
LEFT JOIN EQUIVALENCE_RESULTS e ON e.routine_id = c.routine_id AND e.strategy = c.strategy
LEFT JOIN (SELECT routine_id, LISTAGG(DISTINCT code, ', ') AS aim_ewis FROM AIM_EWIS GROUP BY routine_id) w ON w.routine_id = l.routine_id
GROUP BY 1,2,3,4,5;

CALL CONVERT_AND_CHECK('R09', 'LITERAL');
