import { clampThreshold, FILE_SQL, fillSql, parseFile, verdict } from '@/lib/domain';
import { snowflake } from '@/lib/snowflake';
export const dynamic = 'force-dynamic';
type Row = { QUEUE: string; TICKET_ID: number; TITLE: string; SIMILARITY: number };
export async function POST(req: Request) {
  const body = await req.json().catch(() => null);
  const parsed = parseFile(body);
  if (!parsed.ok) return Response.json({ error: parsed.error }, { status: 400 });
  const threshold = clampThreshold((body as { threshold?: unknown })?.threshold);
  const { text } = parsed.value;
  try {
    const t0 = Date.now();
    // 2 AI calls per click: AI_CLASSIFY + AI_EMBED; matching is plain vector math.
    const { rows } = await snowflake.query<Row>(FILE_SQL, { binds: [text, text] });
    const best = rows[0];
    return Response.json({
      queue: best?.QUEUE ?? null, matches: rows, threshold, aiCalls: 2, ms: Date.now() - t0,
      verdict: best ? verdict(Number(best.SIMILARITY), threshold) : 'new', sql: fillSql(FILE_SQL, [text, text]),
    });
  } catch (e) { console.error(e); return Response.json({ error: 'The AI call failed. Try again.' }, { status: 500 }); }
}
