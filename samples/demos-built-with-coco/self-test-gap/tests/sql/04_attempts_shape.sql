-- PASS when every task has an attempt from all 3 builders, each with code and >= 3 self tests
SELECT IFF(COUNT(*) = 36 AND MIN(ARRAY_SIZE(self_tests)) >= 3 AND COUNT_IF(code IS NULL) = 0, 'PASS', 'FAIL')
FROM COCO_DEMOS.SELF_TEST_GAP.ATTEMPTS WHERE run_label = 'seed';
