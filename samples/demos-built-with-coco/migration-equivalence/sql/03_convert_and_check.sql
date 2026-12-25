USE WAREHOUSE COCO_DEMOS_WH;
USE SCHEMA COCO_DEMOS.MIGRATION_EQUIVALENCE;

-- Convert each legacy routine twice in one INSERT...SELECT (24 AI_COMPLETE calls, claude-haiku-5-5, temperature 0)
CREATE OR REPLACE PROCEDURE CONVERT_ROUTINES(MODEL VARCHAR)
RETURNS INT LANGUAGE SQL EXECUTE AS CALLER AS
$$
BEGIN
  USE SCHEMA COCO_DEMOS.MIGRATION_EQUIVALENCE;
  DELETE FROM CONVERSIONS WHERE strategy IN ('LITERAL', 'SEMANTICS');  -- keeps AIM's rows (sql/05_aim.sql)
  INSERT INTO CONVERSIONS (routine_id, strategy, model, snowflake_sql)
  SELECT l.routine_id, s.strategy, :MODEL,
    AI_COMPLETE(
      model => :MODEL,
      prompt => s.instructions || '\nTables: orders(order_id, customer_id, order_date, status, qty INT, unit_price NUMBER(10,2), discount, sku), customers(customer_id, first_name, middle_name, last_name, region, code). Use these unqualified table names. Return one SELECT statement, no semicolon, no comments.\n\nSQL Server query:\n' || l.tsql,
      model_parameters => {'temperature': 0, 'max_tokens': 4096},
      response_format => TYPE OBJECT(snowflake_sql STRING)
    ):snowflake_sql::VARCHAR
  FROM LEGACY_ROUTINES l
  CROSS JOIN (SELECT * FROM VALUES
    ('LITERAL', 'Translate this SQL Server (T-SQL) query to Snowflake SQL.'),
    ('SEMANTICS', 'Translate this SQL Server (T-SQL) query to Snowflake SQL so it returns exactly the same rows and values as it did on SQL Server with default settings (case-insensitive, accent-sensitive collation; ANSI_PADDING trailing-space rules; integer arithmetic rules; CAST and AVG behavior on integers; SET DATEFIRST 7, us_english). Account for every behavior difference between the two engines.')
  ) s(strategy, instructions);
  RETURN (SELECT COUNT(*) FROM CONVERSIONS);
END;
$$;

CALL CHECK_REFERENCES();
CALL CONVERT_ROUTINES('claude-haiku-5-5');
CALL RUN_EQUIVALENCE_SUITE();
ALTER DYNAMIC TABLE SCOREBOARD REFRESH;
SELECT * FROM SCOREBOARD ORDER BY strategy;
