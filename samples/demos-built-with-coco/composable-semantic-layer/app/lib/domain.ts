// Domain terms from DOMAIN.md: shared revenue layer -> composed domain views; copy-pasted view as the baseline.
export const SCHEMA = 'COCO_DEMOS.COMPOSABLE_SEMANTIC_LAYER';
export const VIEWS = ['SV_CORE_REVENUE', 'SV_FINANCE', 'SV_SALES', 'SV_SALES_COPIED'] as const;
export type ViewName = (typeof VIEWS)[number];
export const VIEW_ROLE: Record<ViewName, string> = {
  SV_CORE_REVENUE: 'Shared revenue layer (central analytics)',
  SV_FINANCE: 'Finance: IMPORTS core, adds cost + margin',
  SV_SALES: 'Sales: selective IMPORTS, adds avg deal size',
  SV_SALES_COPIED: 'Copy-pasted view (no imports)',
};
export const QUARTERS = ['ALL', 'Q1', 'Q2', 'Q3', 'Q4'] as const;
export const STATUSES = ['COMPLETE', 'REFUNDED', 'CANCELLED'] as const;
export const MAX_QUESTION = 4000;
export const MAX_AI_CALLS = 2; // per click: one Cortex Analyst call per compared view

export const revenueSql = (v: ViewName) => `SELECT REGION, SUM(NET_REVENUE) AS NET_REVENUE
FROM SEMANTIC_VIEW(${SCHEMA}.${v}
  DIMENSIONS customer.region, sales_order.order_quarter
  METRICS sales_order.net_revenue)
WHERE (? = 'ALL' OR ORDER_QUARTER = ?)
GROUP BY REGION ORDER BY REGION`;

export const RULE_SQL = `SELECT ORDER_STATUS, COUNTS_AS_REVENUE, SEED_VALUE FROM ${SCHEMA}.REVENUE_RULE ORDER BY ORDER_STATUS`;
export const SET_RULE_SQL = `UPDATE ${SCHEMA}.REVENUE_RULE SET COUNTS_AS_REVENUE = ? WHERE ORDER_STATUS = ?`;
export const RESET_RULE_SQL = `UPDATE ${SCHEMA}.REVENUE_RULE SET COUNTS_AS_REVENUE = SEED_VALUE`;
export const IMPORTS_SQL = `SHOW SEMANTIC VIEWS IN SCHEMA ${SCHEMA}
  ->> SELECT "name" AS NAME, ARRAY_TO_STRING("imports", ',') AS IMPORTS, "comment" AS COMMENT FROM $1 ORDER BY 1`;
export const DDL_SQL = `SELECT GET_DDL('SEMANTIC_VIEW', ?) AS DDL`;
export const QUALITY_SQL = `SELECT SNOWFLAKE.CORE.NULL_COUNT(SELECT CUSTOMER_ID FROM ${SCHEMA}.SALES_ORDER) AS NULL_CUSTOMER_IDS,
  SNOWFLAKE.CORE.DUPLICATE_COUNT(SELECT ORDER_ID FROM ${SCHEMA}.SALES_ORDER) AS DUPLICATE_ORDER_IDS`;
export const ANALYST_PATH = '/api/v2/cortex/analyst/message';

export type Parsed<T> = { ok: true; value: T } | { ok: false; error: string };
const isView = (v: unknown): v is ViewName => typeof v === 'string' && (VIEWS as readonly string[]).includes(v);

export function parseQuarter(q: string | null): string {
  return q && (QUARTERS as readonly string[]).includes(q) ? q : 'ALL';
}
export function parseView(v: unknown): Parsed<ViewName> {
  return isView(v) ? { ok: true, value: v } : { ok: false, error: 'Unknown semantic view.' };
}
export function parseRule(body: unknown): Parsed<{ reset: true } | { status: string; counts: boolean }> {
  const b = (body ?? {}) as { reset?: unknown; status?: unknown; counts?: unknown };
  if (b.reset === true) return { ok: true, value: { reset: true } };
  if (typeof b.status !== 'string' || !(STATUSES as readonly string[]).includes(b.status)) return { ok: false, error: 'Unknown order status.' };
  if (typeof b.counts !== 'boolean') return { ok: false, error: 'counts must be true or false.' };
  return { ok: true, value: { status: b.status, counts: b.counts } };
}
export function parseAsk(body: unknown): Parsed<{ question: string; views: ViewName[] }> {
  const b = (body ?? {}) as { question?: unknown; views?: unknown };
  const question = typeof b.question === 'string' ? b.question.trim() : '';
  if (question.length < 5) return { ok: false, error: 'Type a question of at least 5 characters.' };
  if (question.length > MAX_QUESTION) return { ok: false, error: `Keep the question under ${MAX_QUESTION} characters.` };
  const views = Array.isArray(b.views) ? [...new Set(b.views.filter(isView))] : [];
  if (views.length < 1) return { ok: false, error: 'Pick at least one semantic view.' };
  return { ok: true, value: { question, views: views.slice(0, MAX_AI_CALLS) } };
}
export function analystBody(question: string, view: ViewName) {
  return { messages: [{ role: 'user', content: [{ type: 'text', text: question }] }], semantic_view: `${SCHEMA}.${view}`, stream: false };
}
/** Only run Analyst SQL that is a single read over this demo's semantic views. */
export function isSafeAnalystSql(sql: string): boolean {
  const body = sql.replace(/--[^\n]*/g, '').trim().replace(/;\s*$/, '');
  if (!/^(SELECT|WITH)\b/i.test(body) || body.includes(';')) return false;
  if (/\b(INSERT|UPDATE|DELETE|MERGE|CREATE|ALTER|DROP|TRUNCATE|GRANT|REVOKE|CALL|COPY|PUT|EXECUTE)\b/i.test(body)) return false;
  return body.toUpperCase().includes(`SEMANTIC_VIEW(`) && body.toUpperCase().includes(SCHEMA);
}
export type RegionRow = { REGION: string; NET_REVENUE: number };
/** Drift per view = total net revenue minus the shared core's total. */
export function driftVsCore(byView: Record<string, RegionRow[]>) {
  const total = (rs: RegionRow[] = []) => rs.reduce((s, r) => s + Number(r.NET_REVENUE || 0), 0);
  const core = total(byView.SV_CORE_REVENUE);
  return Object.fromEntries(Object.entries(byView).map(([v, rs]) => [v, { total: total(rs), drift: total(rs) - core, pct: core ? (total(rs) - core) / core : 0 }]));
}
/** Show-me-the-code: fill ? binds with quoted literals (display only, never executed). */
export function fillSql(sql: string, binds: (string | number | boolean)[]) {
  let i = 0;
  return sql.replace(/'(?:[^']|'')*'|\?/g, (m) => {
    if (m !== '?') return m;
    const v = binds[i++];
    return typeof v === 'string' ? `'${v.replace(/'/g, "''")}'` : String(v);
  });
}
