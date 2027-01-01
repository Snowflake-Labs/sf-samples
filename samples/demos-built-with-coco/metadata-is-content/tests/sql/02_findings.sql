-- PASS when every session has a finding with an allowed topic
SELECT IFF(COUNT(*)=40 AND COUNT_IF(TOPIC NOT IN ('health','money','legal','family','none'))=0,'PASS','FAIL') FROM COCO_DEMOS.METADATA_IS_CONTENT.METADATA_FINDINGS;
