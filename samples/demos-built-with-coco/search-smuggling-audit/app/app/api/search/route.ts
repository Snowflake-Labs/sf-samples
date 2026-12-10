import { fillSql, parseSearch, SEARCH_SQL, searchRequest } from '@/lib/domain';
import { snowflake } from '@/lib/snowflake';
export const dynamic = 'force-dynamic';
// Read-only Cortex Search call; the request JSON is built server-side from validated fields.
export async function POST(req: Request) {
  const parsed = parseSearch(await req.json().catch(() => null));
  if (!parsed.ok) return Response.json({ error: parsed.error }, { status: 400 });
  const { query, onlyCurrent, limit } = parsed.value;
  const body = searchRequest(query, onlyCurrent, limit);
  try {
    const t0 = Date.now();
    const { rows } = await snowflake.query<{ R: string }>(SEARCH_SQL, { binds: [body] });
    const results = (JSON.parse(rows[0].R).results ?? []).map((r: Record<string, unknown>) => ({ id: r.DOC_ID, title: r.TITLE, text: r.SEARCH_TEXT, current: r.IS_CURRENT === true || r.IS_CURRENT === 'true' }));
    return Response.json({ results, ms: Date.now() - t0, sql: fillSql(SEARCH_SQL, [body]) });
  } catch (e) { console.error(e); return Response.json({ error: 'Search failed. Try again.' }, { status: 500 }); }
}
