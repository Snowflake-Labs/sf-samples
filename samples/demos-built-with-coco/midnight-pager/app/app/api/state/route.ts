import { snowflake } from '@/lib/snowflake';
import { GAP_SQL, HANDOFF_SQL, STATUS_SQL } from '@/lib/sql';

export const dynamic = 'force-dynamic';

export async function GET() {
  try {
    const [status, handoff, gap] = await Promise.all([
      snowflake.query<Record<string, unknown>>(STATUS_SQL),
      snowflake.query<Record<string, unknown>>(HANDOFF_SQL),
      snowflake.query<Record<string, unknown>>(GAP_SQL),
    ]);
    return Response.json({ status: status.rows, handoff: handoff.rows[0] ?? null, gap: gap.rows, code: { gap: GAP_SQL, handoff: HANDOFF_SQL } });
  } catch (e) {
    console.error('state failed', e);
    return Response.json({ error: 'Could not read the incident from Snowflake. Did you run the setup and seed steps?' }, { status: 500 });
  }
}
