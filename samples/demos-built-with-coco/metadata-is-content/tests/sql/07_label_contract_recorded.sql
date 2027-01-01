-- PASS when the topic-label contract's 40 checks are kept for comparison
SELECT IFF(COUNT_IF(STAGE='label')=40,'PASS','FAIL') FROM COCO_DEMOS.METADATA_IS_CONTENT.LEAK_CHECKS;
