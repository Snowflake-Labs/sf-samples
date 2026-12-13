-- PASS when 12 tasks each have >= 6 hidden tests
SELECT IFF(COUNT(*) = 12 AND MIN(ARRAY_SIZE(hidden_tests)) >= 6, 'PASS', 'FAIL') FROM COCO_DEMOS.SELF_TEST_GAP.CODING_TASKS;
