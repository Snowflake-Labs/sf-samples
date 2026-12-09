SELECT IFF(COUNT(*)=32 AND COUNT_IF(task_type NOT IN ('extraction','classification','arithmetic','reasoning'))=0,'PASS','FAIL') FROM COCO_DEMOS.CROSS_LAB_ROUTER.REQUEST_CLASSIFICATION_LEAN;
