import { PAIRS_SQL, SCOREBOARD_SQL, SCHEMA, num } from '@/lib/domain';
import { snowflake } from '@/lib/snowflake';
export const dynamic = 'force-dynamic';
// The stored run: the scoreboard (dynamic table), the 116 decided candidate pairs, record and pair counts. Read-only.
export async function GET() {
  try {
    const [s, p, c] = await Promise.all([SCOREBOARD_SQL, PAIRS_SQL,
      `SELECT (SELECT COUNT(*) FROM ${SCHEMA}.PARTY_RECORD) AS RECORDS, (SELECT COUNT(*) FROM ${SCHEMA}.PAIR_SIMILARITY) AS PAIRS`]
      .map((q) => snowflake.query<Record<string, unknown>>(q)));
    return Response.json({ scoreboard: s.rows.map(num), pairs: p.rows.map(num), counts: num(c.rows[0] ?? {}) });
  } catch (e) {
    console.error(e);
    return Response.json({ error: e instanceof Error ? e.message : 'Could not load the stored run.' }, { status: 500 });
  }
}
