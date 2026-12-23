import { BOARD_SQL, CHAIN_SQL, GRANTS_SQL, toBoard, toChain, toGrant } from '@/lib/domain';
import { snowflake } from '@/lib/snowflake';
export const dynamic = 'force-dynamic';
// Stored run: the risk board (dynamic table), every grant with its AI proposal and gate decision, and the chain check. Read-only.
export async function GET() {
  try {
    const t0 = Date.now();
    const [b, g, c] = await Promise.all([snowflake.query<Record<string, unknown>>(BOARD_SQL), snowflake.query<Record<string, unknown>>(GRANTS_SQL), snowflake.query<Record<string, unknown>>(CHAIN_SQL)]);
    return Response.json({ board: toBoard(b.rows[0] ?? {}), grants: g.rows.map(toGrant), chain: c.rows.map(toChain), ms: Date.now() - t0 });
  } catch (e) { console.error(e); return Response.json({ error: String((e as Error).message ?? e) }, { status: 500 }); }
}
