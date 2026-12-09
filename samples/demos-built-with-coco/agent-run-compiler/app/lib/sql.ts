export const S = 'COCO_DEMOS.AGENT_RUN_COMPILER';
export const MODEL = 'claude-sonnet-4-5';
export const AGENT_SQL = `SELECT AI_COMPLETE(model => '${MODEL}',
  prompt => 'You are a support agent. Read the policy, reason step by step, then decide.\\nPOLICY: ' || p.policy_text ||
            '\\nREQUEST: amount=$' || ? || ', days_since_delivery=' || ? || ', item_condition=' || ? || ', customer_tier=' || ?,
  response_format => TYPE OBJECT(reasoning STRING, decision STRING)) AS AGENT
FROM ${S}.WORKFLOW_POLICIES p WHERE p.policy_id = 'refund_v1'`;
export const COMPILED_SQL = `SELECT ${S}.APPLY_COMPILED_WORKFLOW(w.spec, ?, ?, ?, ?) AS COMPILED,
       ${S}.EXPECTED_DECISION(?, ?, ?, ?) AS EXPECTED
FROM (SELECT spec FROM ${S}.COMPILED_WORKFLOWS ORDER BY version DESC LIMIT 1) w`;
export const SCOREBOARD_SQL = `SELECT * FROM ${S}.PARITY_SCOREBOARD`;
export const REQUESTS_SQL = `WITH a AS (SELECT * FROM ${S}.AGENT_RUNS QUALIFY ROW_NUMBER() OVER (PARTITION BY request_id ORDER BY run_at DESC)=1),
     c AS (SELECT * FROM ${S}.COMPILED_RUNS QUALIFY ROW_NUMBER() OVER (PARTITION BY request_id ORDER BY run_at DESC, version DESC)=1)
SELECT q.REQUEST_ID, q.AMOUNT, q.DAYS_SINCE_DELIVERY, q.ITEM_CONDITION, q.CUSTOMER_TIER,
       ${S}.EXPECTED_DECISION(q.amount, q.days_since_delivery, q.item_condition, q.customer_tier) AS EXPECTED,
       a.decision AS AGENT_DECISION, a.reason AS AGENT_REASON, a.latency_ms AS AGENT_MS, c.decision AS COMPILED_DECISION, c.latency_ms AS COMPILED_MS
FROM ${S}.REFUND_REQUESTS q LEFT JOIN a USING (request_id) LEFT JOIN c USING (request_id) ORDER BY q.request_id`;
export const SPEC_SQL = `SELECT version AS VERSION, spec AS SPEC, compile_ms AS COMPILE_MS, source_runs AS SOURCE_RUNS FROM ${S}.COMPILED_WORKFLOWS ORDER BY version DESC LIMIT 1`;
export const RECOMPILE_SQL = [`CALL ${S}.COMPILE_WORKFLOW()`, `CALL ${S}.RUN_COMPILED_BATCH()`];

export function fill(sql: string, binds: (string | number)[]) {
  let i = 0;
  return sql.replace(/\?/g, () => { const v = binds[i++]; return typeof v === 'number' ? String(v) : `'${String(v)}'`; });
}
