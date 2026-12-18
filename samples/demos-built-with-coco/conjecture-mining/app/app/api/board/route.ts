import { CORRELATION_SQL, SCOREBOARD_SQL, VERDICTS_SQL } from '@/lib/domain';
import { snowflake } from '@/lib/snowflake';
export const dynamic = 'force-dynamic';
// Stored results: scoreboard, every verdict, and the data's correlation for every gene. Read-only.
export async function GET() {
  try {
    const [scoreboard, verdicts, correlation] = await Promise.all([SCOREBOARD_SQL, VERDICTS_SQL, CORRELATION_SQL].map((s) => snowflake.query<Record<string, unknown>>(s).then((r) => r.rows)));
    return Response.json({ scoreboard, verdicts, correlation });
  } catch (e) { console.error(e); return Response.json({ error: String((e as Error).message ?? e) }, { status: 500 }); }
}
