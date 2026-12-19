SELECT IFF(COUNT(*)=83 AND COUNT_IF(CAUSE NOT IN ('timeout','rate_limit','bad_arguments','auth','not_found'))=0,'PASS','FAIL') FROM COCO_DEMOS.TRAJECTORY_TREE.ERROR_CAUSE;
