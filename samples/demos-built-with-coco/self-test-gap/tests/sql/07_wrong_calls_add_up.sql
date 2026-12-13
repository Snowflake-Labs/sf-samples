-- PASS when wrong ship calls = false greens + false reds for every builder
SELECT IFF(COUNT_IF(wrong_ship_calls <> false_greens + false_reds) = 0 AND COUNT(*) = 3, 'PASS', 'FAIL') FROM COCO_DEMOS.SELF_TEST_GAP.GAP_SCOREBOARD;
