-- PASS when scoreboard rates are within 0..1 and false greens <= self passes
SELECT IFF(COUNT(*) >= 2 AND COUNT_IF(self_pass_rate NOT BETWEEN 0 AND 1 OR hidden_pass_rate NOT BETWEEN 0 AND 1 OR false_greens > self_passes) = 0, 'PASS', 'FAIL')
FROM COCO_DEMOS.SELF_TEST_GAP.GAP_SCOREBOARD;
