-- Live: the small-judge UDF pinpoints a fresh trace whose tool call used the wrong order id (1 model call)
SELECT IFF(V:step::int = 2 AND V:kind::string = 'WRONG_ARG', 'PASS', 'FAIL') AS RESULT FROM (
 SELECT COCO_DEMOS.FAILURE_STEP_FINDER.FIND_FAILURE_STEP_SMALL(
 '[step 1] user/message: Cancel my order Z-4410 please.\n[step 2] agent/tool_call: cancel_order(order_id=''Z-4401'')\n[step 3] tool/tool_result: {"order_id": "Z-4401", "status": "cancelled"}\n[step 4] agent/message: Your order has been cancelled.') AS V);
