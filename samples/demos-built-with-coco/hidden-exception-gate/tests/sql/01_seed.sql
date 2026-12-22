-- PASS when 40 requests, 20 with a hidden exception, all with an answer key
SELECT IFF(COUNT(*)=40 AND COUNT_IF(exception_kind IS NOT NULL)=20 AND COUNT_IF(expected_action IS NULL)=0,'PASS','FAIL') FROM COCO_DEMOS.HIDDEN_EXCEPTION_GATE.REFUND_REQUESTS;
