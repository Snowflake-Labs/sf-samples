-- PASS when leak checks exist for both stages (raw and feed), 40 each
SELECT IFF(COUNT_IF(STAGE='raw')=40 AND COUNT_IF(STAGE='feed')=40,'PASS','FAIL') FROM COCO_DEMOS.METADATA_IS_CONTENT.LEAK_CHECKS;
