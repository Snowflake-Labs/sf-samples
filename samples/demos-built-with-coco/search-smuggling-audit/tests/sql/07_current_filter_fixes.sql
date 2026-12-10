-- the fix the demo claims: the IS_CURRENT attribute filter puts the current doc first for every query
SELECT IFF((SELECT COUNT_IF(FILTERED_GOLD_RANK=1) FROM COCO_DEMOS.SEARCH_SMUGGLING_AUDIT.RETRIEVAL_OUTCOME)=32,'PASS','FAIL');
