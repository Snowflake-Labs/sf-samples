// Domain terms from DOMAIN.md: intake form -> extraction (claim fields + parts table + scores) -> field verdict -> review queue.
export const SCHEMA = 'COCO_DEMOS.MESSY_FORMS_EXTRACT';
export const FORM_COUNT = 12;
export const MAX_TEXT = 4000;
export const MAX_AI_CALLS = 1; // per click: one AI_EXTRACT call
export const CLAIM_FIELDS = ['claim_number', 'customer_name', 'purchase_date', 'product', 'issues', 'express_shipping', 'total'] as const;
export type ClaimField = (typeof CLAIM_FIELDS)[number];

const DESCRIPTIONS: Record<ClaimField, string> = {
  claim_number: 'Claim no. printed top right',
  customer_name: 'Handwritten customer name',
  purchase_date: 'Purchase date as YYYY-MM-DD',
  product: 'The one ticked Product checkbox label',
  issues: 'Labels of all ticked Issue checkboxes, comma separated, in form order',
  express_shipping: 'yes if the Express return shipping box is ticked, else no',
  total: 'Handwritten Total amount, digits only like 123.45',
};
const PARTS = {
  type: 'object', description: 'Parts and labor table', column_ordering: ['part', 'qty', 'unit_price', 'line_total'],
  properties: {
    part: { type: 'array', description: 'Part' }, qty: { type: 'array', description: 'Qty' },
    unit_price: { type: 'array', description: 'Unit price (empty string if the cell is blank)' }, line_total: { type: 'array', description: 'Line total' },
  },
};

/** JSON responseFormat built only from allow-listed fields; passed to AI_EXTRACT as a bound PARSE_JSON(?). */
export function buildResponseFormat(fields: readonly ClaimField[], parts: boolean): string {
  const properties: Record<string, unknown> = {};
  for (const f of fields) properties[f] = { type: 'string', description: DESCRIPTIONS[f] };
  if (parts) properties.parts = PARTS;
  return JSON.stringify({ schema: { type: 'object', properties } });
}

export const EXTRACT_FORM_SQL = `SELECT AI_EXTRACT(
  file => TO_FILE('@${SCHEMA}.FORM_INBOX', f.FILE_NAME),
  responseFormat => PARSE_JSON(?),
  scores => TRUE)::VARIANT AS RESULT
FROM ${SCHEMA}.INTAKE_FORM f WHERE f.FORM_ID = ?`;

export const EXTRACT_TEXT_SQL = `SELECT AI_EXTRACT(
  text => ?,
  responseFormat => PARSE_JSON(?),
  scores => TRUE)::VARIANT AS RESULT`;

export const KEY_SQL = `SELECT FIELD_NAME, EXPECTED_VALUE FROM ${SCHEMA}.ANSWER_KEY WHERE FORM_ID = ?`;
export const PARTS_KEY_SQL = `SELECT LINE_NO, PART, QTY, UNIT_PRICE, LINE_TOTAL FROM ${SCHEMA}.PART_LINE_KEY WHERE FORM_ID = ? ORDER BY LINE_NO`;

export const BOARD_SQL = `SELECT FIELD_NAME, FIELDS, CORRECT, AVG_SCORE, MIN_SCORE
FROM ${SCHEMA}.EXTRACTION_SCOREBOARD ORDER BY FIELD_NAME`;
export const CELLS_SQL = `SELECT COL, IS_EMPTY_CELL, COUNT(*) AS CELLS, COUNT_IF(IS_CORRECT) AS CORRECT
FROM ${SCHEMA}.PART_CELL_VERDICT GROUP BY COL, IS_EMPTY_CELL ORDER BY COL, IS_EMPTY_CELL`;
export const FIELD_DETAIL_SQL = `SELECT FORM_ID, EXPECTED_VALUE, EXTRACTED_VALUE, SCORE, IS_CORRECT
FROM ${SCHEMA}.FIELD_VERDICT WHERE FIELD_NAME = ? ORDER BY FORM_ID`;
export const QUEUE_SQL = `SELECT FORM_ID, FIELD_NAME, EXTRACTED_VALUE, SCORE, IS_CORRECT
FROM ${SCHEMA}.FIELD_VERDICT
WHERE SCORE < ?
ORDER BY SCORE, FORM_ID, FIELD_NAME`;

export type Parsed<T> = { ok: true; value: T } | { ok: false; error: string };

export function pickFields(raw: unknown): ClaimField[] {
  if (!Array.isArray(raw)) return [...CLAIM_FIELDS];
  const set = new Set(raw.filter((x): x is string => typeof x === 'string'));
  return CLAIM_FIELDS.filter((f) => set.has(f));
}

export function parseExtractForm(body: unknown): Parsed<{ formId: number; fields: ClaimField[]; parts: boolean }> {
  const b = (body ?? {}) as { formId?: unknown; fields?: unknown; parts?: unknown };
  const id = typeof b.formId === 'number' ? b.formId : NaN;
  if (!Number.isInteger(id) || id < 1 || id > FORM_COUNT) return { ok: false, error: `Pick a form from 1 to ${FORM_COUNT}.` };
  const fields = pickFields(b.fields);
  const parts = b.parts === true;
  if (!fields.length && !parts) return { ok: false, error: 'Pick at least one field to extract.' };
  return { ok: true, value: { formId: id, fields, parts } };
}

export function parseExtractText(body: unknown): Parsed<{ text: string; fields: ClaimField[] }> {
  const b = (body ?? {}) as { text?: unknown; fields?: unknown };
  const text = typeof b.text === 'string' ? b.text.trim().slice(0, MAX_TEXT) : '';
  if (text.length < 10) return { ok: false, error: 'Paste at least 10 characters of claim text.' };
  const fields = pickFields(b.fields);
  if (!fields.length) return { ok: false, error: 'Pick at least one field to extract.' };
  return { ok: true, value: { text, fields } };
}

export function clampThreshold(v: unknown): number {
  const n = typeof v === 'number' ? v : Number(v);
  if (!Number.isFinite(n)) return 0.95;
  return Math.round(Math.min(1, Math.max(0.5, n)) * 100) / 100;
}
export const parseQueue = (body: unknown) => ({ threshold: clampThreshold((body as { threshold?: unknown })?.threshold) });

/** Same normalization as the NORMALIZE_VALUE SQL function, for the live compare. */
export function normalize(v: unknown): string {
  const s = String(v ?? '').trim().toLowerCase();
  return ['', 'none', 'null', 'n/a'].includes(s) ? '' : s.replace(/[\s$]+/g, ' ');
}

/** The statement as it ran, with bound values inlined for the Show-me-the-code panel. */
export function fillSql(sql: string, binds: (string | number)[]): string {
  let i = 0;
  return sql.replace(/\?/g, () => {
    const v = binds[i++];
    return typeof v === 'number' ? String(v) : `'${String(v).replace(/'/g, "''")}'`;
  });
}
