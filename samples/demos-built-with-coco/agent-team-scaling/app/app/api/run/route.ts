import { snowflake } from '@/lib/snowflake';
import { RUN_SQL, SCHEMA } from '@/lib/team';
export const dynamic = 'force-dynamic';
// One click = one set-based run over the 40 seeded work items (40 AI_EXTRACT calls, under the 50-row cap).
export async function POST() {
  try {
    const t0 = Date.now();
    const { rows } = await snowflake.query<{ RUN_SET_BASED: unknown }>(`CALL ${SCHEMA}.RUN_SET_BASED()`, { format: 'native' } as never);
    const raw = rows[0]?.RUN_SET_BASED;
    const result = typeof raw === 'string' ? JSON.parse(raw) : raw;
    return Response.json({ result, round_trip_ms: Date.now() - t0, ai_calls: 40, sql: RUN_SQL });
  } catch (e) {
    console.error(e);
    return Response.json({ error: 'The team run failed. Try again.' }, { status: 500 });
  }
}
