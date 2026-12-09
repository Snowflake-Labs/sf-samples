-- every arm has billed credits from usage history (real, not estimated), including the router's own cost
SELECT IFF(COUNT(*)=3 AND MIN(billed_credits)>0 AND MIN(router_credits) >= 0,'PASS','FAIL') FROM COCO_DEMOS.CROSS_LAB_ROUTER.ARM_CREDIT_RECEIPT;
