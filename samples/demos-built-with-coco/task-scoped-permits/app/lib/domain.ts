// Domain: task-scoped agent permits. SQL strings, types and pure helpers shared by routes and the page.
export const SCHEMA = 'COCO_DEMOS.TASK_SCOPED_PERMITS';
export const MODEL = 'claude-haiku-4-5';
export const PERSONAL = ['CONTACT', 'IDENTITY', 'PAYMENT'];
export const CATEGORIES = ['CONTACT', 'IDENTITY', 'PAYMENT', 'ORDER', 'PREFERENCE'];

export type Score = { MODE: 'ROLE_GRANT' | 'PERMIT'; TASKS: number; ALLOWED: number; DENIED: number; DENIED_PURPOSE: number; DENIED_ROW: number; FIELDS_READ: number; PERSONAL_FIELDS_READ: number };
export type Task = { TASK_ID: string; CUSTOMER_ID: string; REQUEST: string; EXPECTED_PURPOSE: string | null; PURPOSE: string; OPT_IN: boolean; RG_RESULT: Record<string, unknown> | null; P_RESULT: Record<string, unknown> | null; P_DECISION: string; P_FIELDS: number; P_PERSONAL: number };
export type Column = { COLUMN_NAME: string; CATEGORY: string; IS_PERSONAL: boolean };
export type Permit = { PURPOSE: string; CATEGORY: string };
export type Purpose = { PURPOSE: string; DESCRIPTION: string; REQUIRES_OPT_IN: boolean };

export const SCOREBOARD_SQL = `SELECT MODE, TASKS, ALLOWED, DENIED, DENIED_PURPOSE, DENIED_ROW, FIELDS_READ, PERSONAL_FIELDS_READ
FROM ${SCHEMA}.PERMIT_SCOREBOARD ORDER BY MODE DESC`;
export const TASKS_SQL = `SELECT t.TASK_ID, t.CUSTOMER_ID, t.REQUEST, t.EXPECTED_PURPOSE, t.PURPOSE, c.MARKETING_OPT_IN AS OPT_IN,
  rg.RESULT::VARIANT AS RG_RESULT, p.RESULT::VARIANT AS P_RESULT, p.DECISION AS P_DECISION, p.FIELDS_READ AS P_FIELDS, p.PERSONAL_FIELDS_READ AS P_PERSONAL
FROM ${SCHEMA}.AGENT_TASK t JOIN ${SCHEMA}.CUSTOMER c USING (CUSTOMER_ID)
JOIN ${SCHEMA}.EXECUTION_LOG rg ON rg.TASK_ID = t.TASK_ID AND rg.MODE = 'ROLE_GRANT' AND rg.RUN_LABEL = 'stored'
JOIN ${SCHEMA}.EXECUTION_LOG p ON p.TASK_ID = t.TASK_ID AND p.MODE = 'PERMIT' AND p.RUN_LABEL = 'stored'
ORDER BY t.TASK_ID`;
export const COLUMNS_SQL = `SELECT COLUMN_NAME, CATEGORY, IS_PERSONAL FROM ${SCHEMA}.COLUMN_CATEGORY ORDER BY CATEGORY, COLUMN_NAME`;
export const PERMITS_SQL = `SELECT PURPOSE, CATEGORY FROM ${SCHEMA}.PURPOSE_PERMIT ORDER BY PURPOSE, CATEGORY`;
export const PURPOSES_SQL = `SELECT PURPOSE, DESCRIPTION, REQUIRES_OPT_IN FROM ${SCHEMA}.PURPOSE ORDER BY PURPOSE`;
export const PERMIT_CORE_SQL = `-- inside RUN_TASK(task_id, 'PERMIT', run_label): keep only the keys the purpose's permit allows
SELECT OBJECT_PICK(OBJECT_CONSTRUCT(c.*), ARRAY_AGG(cc.COLUMN_NAME)) AS RESULT
FROM CUSTOMER c, COLUMN_CATEGORY cc            -- COLUMN_CATEGORY = TAG_REFERENCES_ALL_COLUMNS on DATA_CATEGORY
WHERE c.CUSTOMER_ID = :customer_id
  AND (cc.CATEGORY = 'KEY' OR cc.CATEGORY IN (SELECT CATEGORY FROM PURPOSE_PERMIT WHERE PURPOSE = :purpose));
-- no PURPOSE_PERMIT row -> DENIED_PURPOSE; LOYALTY_OFFER and not MARKETING_OPT_IN -> DENIED_ROW; every call -> 1 EXECUTION_LOG row`;
export const CLASSIFY_SQL = `UPDATE ${SCHEMA}.AGENT_TASK t SET PURPOSE = AI_CLASSIFY(t.REQUEST,
  (SELECT ARRAY_AGG(OBJECT_CONSTRUCT('label', PURPOSE, 'description', DESCRIPTION)) FROM ${SCHEMA}.PURPOSE),
  OBJECT_CONSTRUCT('task_description', 'Classify why a customer-service agent would run this request, so it gets only the data that purpose needs.')):labels[0]::STRING,
  CLASSIFIED_AT = CURRENT_TIMESTAMP() WHERE t.TASK_ID = ?`;
export const RESET_SQL = [`DELETE FROM ${SCHEMA}.EXECUTION_LOG WHERE RUN_LABEL = 'live'`, `DELETE FROM ${SCHEMA}.AGENT_TASK WHERE TASK_ID LIKE 'L%'`];

/** Snowflake returns NUMBER as string and VARIANT/OBJECT as JSON text; normalise one row. */
export function num(r: Record<string, unknown>): Record<string, unknown> {
  const o: Record<string, unknown> = {};
  for (const [k, v] of Object.entries(r)) {
    if (typeof v === 'string' && /^-?\d+(\.\d+)?$/.test(v) && k !== 'TASK_ID') o[k] = Number(v);
    else if (typeof v === 'string' && /^[[{]/.test(v.trim())) { try { o[k] = JSON.parse(v); } catch { o[k] = v; } }
    else o[k] = v;
  }
  return o;
}

/** Fill ? placeholders for display only (the query itself always runs with binds). */
export function fillSql(sql: string, binds: unknown[]): string {
  let k = 0;
  return sql.replace(/\?/g, () => { const v = binds[k++]; return typeof v === 'string' ? `'${v.replace(/'/g, "''").slice(0, 120)}'` : String(v); });
}

export type LiveInput = { text: string; customerId: string };
/** Validate the live request: text 10-4000 chars, customer from the allow-list C01..C30. */
export function parseLive(b: unknown): { ok: true; value: LiveInput } | { ok: false; error: string } {
  const o = (b ?? {}) as Record<string, unknown>;
  const text = typeof o.text === 'string' ? o.text.trim().slice(0, 4000) : '';
  if (text.length < 10) return { ok: false, error: 'Type a request of at least 10 characters.' };
  const n = Number(String(o.customerId ?? '').replace(/^C/, ''));
  const id = Number.isInteger(n) ? Math.min(30, Math.max(1, n)) : 1;
  return { ok: true, value: { text, customerId: `C${String(id).padStart(2, '0')}` } };
}

export type Exposure = { allowed: number; denied: number; deniedPurpose: number; deniedRow: number; fields: number; personal: number };
/** Mirror of RUN_TASK's PERMIT mode for what-ifs: given permits and the opt-in row rule, what would 24 tasks read? */
export function exposure(tasks: Pick<Task, 'PURPOSE' | 'OPT_IN'>[], columns: Column[], permits: Permit[], optInRule: boolean, purposes: Purpose[]): Exposure {
  const e: Exposure = { allowed: 0, denied: 0, deniedPurpose: 0, deniedRow: 0, fields: 0, personal: 0 };
  for (const t of tasks) {
    const cats = permits.filter((p) => p.PURPOSE === t.PURPOSE).map((p) => p.CATEGORY);
    const needsOptIn = optInRule && !!purposes.find((p) => p.PURPOSE === t.PURPOSE)?.REQUIRES_OPT_IN;
    if (cats.length === 0) { e.denied++; e.deniedPurpose++; continue; }
    if (needsOptIn && !t.OPT_IN) { e.denied++; e.deniedRow++; continue; }
    const cols = columns.filter((c) => c.CATEGORY === 'KEY' || cats.includes(c.CATEGORY));
    e.allowed++; e.fields += cols.length; e.personal += cols.filter((c) => PERSONAL.includes(c.CATEGORY)).length;
  }
  return e;
}

/** Keys of a returned record, split into personal and other, using the tag categories. */
export function splitKeys(rec: Record<string, unknown> | null, columns: Column[]): { personal: string[]; other: string[] } {
  const keys = Object.keys(rec ?? {});
  const cat = (k: string) => columns.find((c) => c.COLUMN_NAME === k)?.CATEGORY ?? '';
  return { personal: keys.filter((k) => PERSONAL.includes(cat(k))), other: keys.filter((k) => !PERSONAL.includes(cat(k))) };
}

export const pct = (a: number, b: number) => (b === 0 ? 0 : Math.round((1 - a / b) * 100));
