USE SCHEMA COCO_DEMOS.VERIFIER_CHECKED_REWRITES;
-- Guard: a single read-only SELECT/WITH over this schema's tables only (no ;, no DML/DDL, no 3-part names).
CREATE FUNCTION IF NOT EXISTS IS_READ_ONLY_SELECT(q STRING)
RETURNS BOOLEAN AS
$$
  REGEXP_LIKE(TRIM(UPPER(q)), '^(SELECT|WITH)[^;]*$', 's')
  AND NOT REGEXP_LIKE(UPPER(q), '.*(^|[^A-Z0-9_])(INSERT|UPDATE|DELETE|MERGE|CREATE|DROP|ALTER|GRANT|REVOKE|CALL|COPY|PUT|GET|TRUNCATE|EXECUTE|USE|SYSTEM\\$[A-Z_]*|INFORMATION_SCHEMA|ACCOUNT_USAGE|SNOWFLAKE|RESULT_SCAN|IDENTIFIER|TABLE)([^A-Z0-9_]|$).*', 's')
  AND NOT REGEXP_LIKE(q, '.*[A-Za-z0-9_"]+\\.[A-Za-z0-9_"]+\\.[A-Za-z0-9_"]+.*', 's')
  AND LENGTH(q) <= 4000
$$;

-- Verifier: fingerprints both queries (row count + order-free HASH_AGG over every row) and counts rows in a symmetric EXCEPT.
CREATE PROCEDURE IF NOT EXISTS CHECK_PAIR(original_sql STRING, rewrite_sql STRING)
RETURNS VARIANT LANGUAGE SQL EXECUTE AS OWNER AS
$$
DECLARE
  t0 TIMESTAMP_LTZ DEFAULT CURRENT_TIMESTAMP();
  oc INT; oh INT; rc INT; rh INT; diff INT DEFAULT NULL; ok BOOLEAN; rs RESULTSET;
BEGIN
  SELECT COCO_DEMOS.VERIFIER_CHECKED_REWRITES.IS_READ_ONLY_SELECT(:rewrite_sql) INTO :ok;
  IF (NOT ok) THEN RETURN OBJECT_CONSTRUCT('status','REJECTED','note','not a single read-only SELECT over the demo tables'); END IF;
  rs := (EXECUTE IMMEDIATE 'SELECT COUNT(*) c, HASH_AGG(*) h FROM (' || :original_sql || ')');
  FOR r IN rs DO oc := r.c; oh := r.h; END FOR;
  BEGIN
    rs := (EXECUTE IMMEDIATE 'SELECT COUNT(*) c, HASH_AGG(*) h FROM (' || :rewrite_sql || ')');
    FOR r IN rs DO rc := r.c; rh := r.h; END FOR;
  EXCEPTION WHEN OTHER THEN
    RETURN OBJECT_CONSTRUCT('status','DIFFERS','note','rewrite failed to run: ' || LEFT(SQLERRM, 200), 'orig_rows', oc);
  END;
  BEGIN
    rs := (EXECUTE IMMEDIATE 'SELECT COUNT(*) d FROM ((SELECT * FROM (' || :original_sql || ') EXCEPT SELECT * FROM (' || :rewrite_sql || ')) UNION ALL (SELECT * FROM (' || :rewrite_sql || ') EXCEPT SELECT * FROM (' || :original_sql || ')))');
    FOR r IN rs DO diff := r.d; END FOR;
  EXCEPTION WHEN OTHER THEN diff := NULL;
  END;
  RETURN OBJECT_CONSTRUCT('status', IFF(oc = rc AND oh = rh, 'SAME', 'DIFFERS'),
    'orig_rows', oc, 'rewrite_rows', rc, 'orig_hash', oh::STRING, 'rewrite_hash', rh::STRING, 'diff_rows', diff,
    'ms', DATEDIFF(millisecond, t0, CURRENT_TIMESTAMP()));
END;
$$;
