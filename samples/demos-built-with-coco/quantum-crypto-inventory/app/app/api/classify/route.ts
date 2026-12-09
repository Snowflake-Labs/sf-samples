import { CLASSIFY_SQL, fillBinds, QUANTUM_VULNERABLE, validateSnippet, type AlgorithmFamily } from '@/lib/inventory';
import { snowflake } from '@/lib/snowflake';

export const dynamic = 'force-dynamic';
export const MAX_AI_CALLS_PER_CLICK = 1;

export async function POST(req: Request) {
  let body: unknown;
  try { body = await req.json(); } catch { return Response.json({ error: 'Invalid JSON.' }, { status: 400 }); }
  const v = validateSnippet((body as { snippet?: unknown })?.snippet);
  if (!v.ok) return Response.json({ error: v.error }, { status: 400 });
  try {
    const t0 = Date.now();
    const { rows } = await snowflake.query<{ FAMILY: string }>(CLASSIFY_SQL, { binds: [v.snippet] });
    const family = rows[0]?.FAMILY ?? 'UNKNOWN';
    return Response.json({
      family, ms: Date.now() - t0, aiCalls: MAX_AI_CALLS_PER_CLICK,
      quantumVulnerable: QUANTUM_VULNERABLE.includes(family as AlgorithmFamily),
      sql: fillBinds(CLASSIFY_SQL, [v.snippet]),
    });
  } catch (e) {
    console.error('classify error', e);
    return Response.json({ error: 'The classifier call failed. Try again.' }, { status: 500 });
  }
}
