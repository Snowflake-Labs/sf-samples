-- PASS when the scoreboard shows fewer leaks after the contract than before
SELECT IFF(FEED_LEAKS < RAW_LEAKS,'PASS','FAIL') FROM COCO_DEMOS.METADATA_IS_CONTENT.EXPORT_SCOREBOARD;
