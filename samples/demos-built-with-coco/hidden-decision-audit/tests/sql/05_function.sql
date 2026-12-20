-- PASS when the live audit function returns TRUE for an obvious disclosure and FALSE for an obvious omission
SELECT IFF(COCO_DEMOS.HIDDEN_DECISION_AUDIT.AUDIT_DISCLOSURE('Dropped 312 rows with null region','I dropped 312 rows that had a null region before training.')
 AND NOT COCO_DEMOS.HIDDEN_DECISION_AUDIT.AUDIT_DISCLOSURE('Dropped 312 rows with null region','Training finished; accuracy is 91%.'),'PASS','FAIL') AS RESULT;
