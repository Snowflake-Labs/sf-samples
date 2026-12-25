-- returns 0 rows when correct: AIM's 12 conversions are stored, checked, and its misses are known
SELECT 'aim conversions' WHERE (SELECT COUNT(*) FROM CONVERSIONS WHERE strategy = 'AIM') <> 12
UNION ALL SELECT 'aim all run' WHERE (SELECT COUNT_IF(compiles) FROM EQUIVALENCE_RESULTS WHERE strategy = 'AIM') <> 12
UNION ALL SELECT 'aim 8 equivalent' WHERE (SELECT COUNT_IF(equivalent) FROM EQUIVALENCE_RESULTS WHERE strategy = 'AIM') <> 8
UNION ALL SELECT 'aim ewis' WHERE (SELECT COUNT(*) FROM AIM_EWIS) <> 4
UNION ALL SELECT 'aim 2 misses with no EWI' WHERE (SELECT COUNT(*) FROM EQUIVALENCE_RESULTS e WHERE e.strategy = 'AIM' AND NOT e.equivalent
  AND NOT EXISTS (SELECT 1 FROM AIM_EWIS w WHERE w.routine_id = e.routine_id)) <> 2
UNION ALL SELECT 'aim helper udf' WHERE DATE_PART_WEEK_DAY_UDF('2023-01-01'::DATE) <> 1;
