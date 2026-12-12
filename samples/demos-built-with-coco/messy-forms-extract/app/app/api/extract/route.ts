import { EXTRACT_FORM_SQL, KEY_SQL, PARTS_KEY_SQL, buildResponseFormat, fillSql, normalize, parseExtractForm } from '@/lib/domain';
import { snowflake } from '@/lib/snowflake';
export const dynamic = 'force-dynamic';
type Result = { response?: Record<string, unknown>; scoring?: { scores?: Record<string, { score?: number }> }; error?: string | null };
// Read-only: one AI_EXTRACT call on one stored form, then a plain-SQL compare to the answer key.
export async function POST(req: Request) {
  const parsed = parseExtractForm(await req.json().catch(() => null));
  if (!parsed.ok) return Response.json({ error: parsed.error }, { status: 400 });
  const { formId, fields, parts } = parsed.value;
  const format = buildResponseFormat(fields, parts);
  try {
    const t0 = Date.now();
    const { rows } = await snowflake.query<{ RESULT: Result | string }>(EXTRACT_FORM_SQL, { binds: [format, formId] });
    const ms = Date.now() - t0;
    const raw = rows[0]?.RESULT; const res: Result = typeof raw === 'string' ? JSON.parse(raw) : (raw ?? {});
    const key = (await snowflake.query<{ FIELD_NAME: string; EXPECTED_VALUE: string }>(KEY_SQL, { binds: [formId] })).rows;
    const expected = Object.fromEntries(key.map((k) => [k.FIELD_NAME, k.EXPECTED_VALUE]));
    const out = fields.map((f) => {
      const value = res.response?.[f];
      return { field: f, value: value == null ? '' : String(value), expected: expected[f] ?? '', score: res.scoring?.scores?.[f]?.score ?? null, correct: normalize(value) === normalize(expected[f]) };
    });
    let table = null;
    if (parts) {
      const pk = (await snowflake.query<{ LINE_NO: number; PART: string; QTY: string; UNIT_PRICE: string; LINE_TOTAL: string }>(PARTS_KEY_SQL, { binds: [formId] })).rows;
      const got = (res.response?.parts ?? {}) as Record<string, unknown[]>;
      const cols = ['part', 'qty', 'unit_price', 'line_total'] as const;
      table = { score: res.scoring?.scores?.parts?.score ?? null, rows: pk.map((k, i) => cols.map((c) => {
        const exp = { part: k.PART, qty: k.QTY, unit_price: k.UNIT_PRICE, line_total: k.LINE_TOTAL }[c];
        const v = got[c]?.[i]; return { col: c, value: v == null ? '' : String(v), expected: exp, correct: normalize(v) === normalize(exp), empty: exp === '' };
      })) };
    }
    return Response.json({ fields: out, table, ms, calls: 1, sql: fillSql(EXTRACT_FORM_SQL, [format, formId]) });
  } catch (e) { console.error(e); return Response.json({ error: 'AI_EXTRACT failed. Try again.' }, { status: 500 }); }
}
