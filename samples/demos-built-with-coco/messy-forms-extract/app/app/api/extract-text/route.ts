import { EXTRACT_TEXT_SQL, buildResponseFormat, fillSql, parseExtractText } from '@/lib/domain';
import { snowflake } from '@/lib/snowflake';
export const dynamic = 'force-dynamic';
type Result = { response?: Record<string, unknown>; scoring?: { scores?: Record<string, { score?: number }> } };
// Read-only: one AI_EXTRACT call over the viewer's pasted text (bound, capped at 4,000 chars).
export async function POST(req: Request) {
  const parsed = parseExtractText(await req.json().catch(() => null));
  if (!parsed.ok) return Response.json({ error: parsed.error }, { status: 400 });
  const { text, fields } = parsed.value;
  const format = buildResponseFormat(fields, false);
  try {
    const t0 = Date.now();
    const { rows } = await snowflake.query<{ RESULT: Result | string }>(EXTRACT_TEXT_SQL, { binds: [text, format] });
    const raw = rows[0]?.RESULT; const res: Result = typeof raw === 'string' ? JSON.parse(raw) : (raw ?? {});
    const out = fields.map((f) => ({ field: f, value: res.response?.[f] == null ? '' : String(res.response[f]), score: res.scoring?.scores?.[f]?.score ?? null }));
    return Response.json({ fields: out, ms: Date.now() - t0, calls: 1, sql: fillSql(EXTRACT_TEXT_SQL, [text, format]) });
  } catch (e) { console.error(e); return Response.json({ error: 'AI_EXTRACT failed. Try again.' }, { status: 500 }); }
}
