export const SCHEMA = 'COCO_DEMOS.PORTABLE_AGENT_CONTEXT';

export function askSql(agent: string, question: string) {
  return { sql: `CALL ${SCHEMA}.ASK_AGENT(?, ?, NULL, 'live')`, binds: [agent, question] };
}

export function revokeSql(action: 'revoke' | 'restore', itemId: string) {
  return action === 'revoke'
    ? { sql: `INSERT INTO ${SCHEMA}.CONTEXT_REVOCATION (ITEM_ID, REASON) VALUES (?, 'revoked in demo app')`, binds: [itemId] }
    : { sql: `DELETE FROM ${SCHEMA}.CONTEXT_REVOCATION WHERE ITEM_ID = ?`, binds: [itemId] };
}

export const PACK_SQL = `SELECT ITEM_ID, KIND, TITLE, BODY FROM ${SCHEMA}.CONTEXT_ITEM ORDER BY ITEM_ID`;
export const REVOKED_SQL = `SELECT DISTINCT ITEM_ID FROM ${SCHEMA}.CONTEXT_REVOCATION ORDER BY ITEM_ID`;
export const SCORECARD_SQL = `SELECT PHASE, AGENT_ID, MODEL, ANSWERS, CITED_STALE_RULE, RETRIEVED_STALE_RULE, METRIC_MIN, METRIC_MAX, AVG_LATENCY_MS
FROM ${SCHEMA}.PORTABILITY_SCORECARD WHERE RUN_ID = (SELECT MAX(RUN_ID) FROM ${SCHEMA}.PORTABILITY_SCORECARD)
ORDER BY PHASE DESC, AGENT_ID`;
export const RESET_SQL = `DELETE FROM ${SCHEMA}.CONTEXT_REVOCATION`;

/** Fill binds into the statement for display only (never executed). */
export function display(sql: string, binds: string[]) {
  let i = 0;
  return sql.replace(/\?/g, () => `'${String(binds[i++] ?? '').replace(/'/g, "''")}'`);
}

export const ASK_AGENT_BODY = `-- inside ASK_AGENT (one turn, any agent)
SELECT ITEM_ID, BODY FROM CONTEXT_ITEM          -- row access policy CONTEXT_ACCESS hides revoked items
 ORDER BY VECTOR_COSINE_SIMILARITY(EMBEDDING,
          AI_EMBED('snowflake-arctic-embed-l-v2.0', :question)) DESC LIMIT 4;
SELECT NET_REVENUE FROM SEMANTIC_VIEW(REVENUE_METRICS METRICS sales_order.net_revenue);
SELECT AI_COMPLETE(model => :agent_model, prompt => :persona || :context || :metric,
       model_parameters => {'temperature': 0},
       response_format => {'type':'json','schema':{...answer, cited_item_ids...}});`;
