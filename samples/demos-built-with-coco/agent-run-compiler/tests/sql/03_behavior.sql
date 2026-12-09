-- compiled workflow must match the policy on all 40 requests, and be much faster than the agent
SELECT 'FAIL compiled accuracy '||compiled_correct r FROM COCO_DEMOS.AGENT_RUN_COMPILER.PARITY_SCOREBOARD WHERE compiled_correct < total_requests
UNION ALL SELECT 'FAIL speedup' FROM COCO_DEMOS.AGENT_RUN_COMPILER.PARITY_SCOREBOARD WHERE agent_ms_per_run < 10*compiled_ms_per_run
UNION ALL SELECT 'FAIL break_even null' FROM COCO_DEMOS.AGENT_RUN_COMPILER.PARITY_SCOREBOARD WHERE break_even_runs IS NULL
UNION ALL SELECT 'FAIL udf' WHERE COCO_DEMOS.AGENT_RUN_COMPILER.EXPECTED_DECISION(50,10,'new','standard') <> 'APPROVE'
   OR COCO_DEMOS.AGENT_RUN_COMPILER.EXPECTED_DECISION(50,40,'new','standard') <> 'DENY'
   OR COCO_DEMOS.AGENT_RUN_COMPILER.EXPECTED_DECISION(50,40,'new','gold') <> 'APPROVE'
   OR COCO_DEMOS.AGENT_RUN_COMPILER.EXPECTED_DECISION(500,5,'new','standard') <> 'ESCALATE';
