-- PASS when RUN_TESTS grades a known-good solution 2/2
SELECT IFF(COCO_DEMOS.SELF_TEST_GAP.RUN_TESTS('def solve(a,b):\n    return a+b', PARSE_JSON('[{"args":[1,2],"expected":3},{"args":[2,2],"expected":4}]')):passed::INT = 2, 'PASS', 'FAIL');
