import { AGENT_EDGES_SQL, FINDINGS_SQL, FLEET_SQL, HUMAN_EDGES_SQL, RESEARCHERS_SQL, SPOT_CHECK_SQL, TOTALS_SQL } from '@/lib/domain';
import { snowflake } from '@/lib/snowflake';
export const dynamic = 'force-dynamic';

// Read-only: the fleet, its message graph, the findings and the spot-check baseline, with timing.
export async function GET() {
  try {
    const t0 = Date.now();
    const [fleet, people, agentEdges, humanEdges, totals, findings, spot] = await Promise.all(
      [FLEET_SQL, RESEARCHERS_SQL, AGENT_EDGES_SQL, HUMAN_EDGES_SQL, TOTALS_SQL, FINDINGS_SQL, SPOT_CHECK_SQL].map((q) => snowflake.query(q)));
    return Response.json({
      fleet: fleet.rows, researchers: people.rows, agentEdges: agentEdges.rows, humanEdges: humanEdges.rows,
      totals: totals.rows[0], findings: findings.rows, spot: spot.rows[0], ms: Date.now() - t0,
    });
  } catch (e) {
    console.error(e);
    return Response.json({ error: e instanceof Error ? e.message : 'Could not load the fleet.' }, { status: 500 });
  }
}
