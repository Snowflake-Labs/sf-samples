-- PASS when every form has one extraction with a response object and a scores object
SELECT IFF(COUNT(DISTINCT FORM_ID) = 12 AND COUNT_IF(RESULT:response IS NULL OR RESULT:scoring IS NULL) = 0, 'PASS', 'FAIL') AS RESULT
FROM COCO_DEMOS.MESSY_FORMS_EXTRACT.EXTRACTION;
