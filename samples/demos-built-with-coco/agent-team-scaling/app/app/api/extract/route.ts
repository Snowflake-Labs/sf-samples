import { snowflake } from '@/lib/snowflake';
import { EXTRACT_SQL, validateText } from '@/lib/team';
export const dynamic = 'force-dynamic';
export async function POST(req: Request) {
  const body = await req.json().catch(() => ({}));
  const v = validateText((body as { text?: unknown }).text);
  if (!v.ok) return Response.json({ error: v.error }, { status: 400 });
  try {
    const t0 = Date.now();
    const { rows } = await snowflake.query<{ TOTAL: string }>(EXTRACT_SQL, { binds: [v.text] });
    const preview = v.text.length > 80 ? v.text.slice(0, 80) + '...' : v.text;
    return Response.json({ total: rows[0]?.TOTAL ?? null, latency_ms: Date.now() - t0, ai_calls: 1, sql: EXTRACT_SQL.replace('?', `'${preview.replaceAll("'", "''")}'`) });
  } catch (e) {
    console.error(e);
    return Response.json({ error: 'The model call failed. Try again.' }, { status: 500 });
  }
}
