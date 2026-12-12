-- PASS when the dynamic table holds one verdict per answer-key field, all non-null
SELECT IFF(COUNT(*) = 84 AND COUNT_IF(IS_CORRECT IS NULL) = 0, 'PASS', 'FAIL') AS RESULT
FROM COCO_DEMOS.MESSY_FORMS_EXTRACT.FIELD_VERDICT;
