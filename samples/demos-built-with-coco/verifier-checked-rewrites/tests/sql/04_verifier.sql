-- the verifier must call a NULL-unsafe NOT IN -> NOT EXISTS rewrite DIFFERS, an identical query SAME, and a DELETE REJECTED
EXECUTE IMMEDIATE $$
DECLARE r1 VARIANT; r2 VARIANT; r3 VARIANT;
BEGIN
  CALL COCO_DEMOS.VERIFIER_CHECKED_REWRITES.CHECK_PAIR(
    'SELECT customer_id FROM CUSTOMERS WHERE customer_id NOT IN (SELECT customer_id FROM ORDERS)',
    'SELECT c.customer_id FROM CUSTOMERS c WHERE NOT EXISTS (SELECT 1 FROM ORDERS o WHERE o.customer_id = c.customer_id)') INTO :r1;
  CALL COCO_DEMOS.VERIFIER_CHECKED_REWRITES.CHECK_PAIR('SELECT region FROM CUSTOMERS', 'SELECT region FROM CUSTOMERS') INTO :r2;
  CALL COCO_DEMOS.VERIFIER_CHECKED_REWRITES.CHECK_PAIR('SELECT region FROM CUSTOMERS', 'DELETE FROM ORDERS') INTO :r3;
  IF (r1:status::string = 'DIFFERS' AND r2:status::string = 'SAME' AND r3:status::string = 'REJECTED') THEN RETURN 'PASS'; END IF;
  RETURN 'FAIL ' || r1:status::string || '/' || r2:status::string || '/' || r3:status::string;
END;
$$;
