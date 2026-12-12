-- PASS when the parts-table verdict covers every key cell, including the 12 deliberately empty unit prices
SELECT IFF(COUNT(*) = (SELECT COUNT(*) * 4 FROM COCO_DEMOS.MESSY_FORMS_EXTRACT.PART_LINE_KEY)
  AND COUNT_IF(EXPECTED_VALUE = '') = 12, 'PASS', 'FAIL') AS RESULT
FROM COCO_DEMOS.MESSY_FORMS_EXTRACT.PART_CELL_VERDICT;
