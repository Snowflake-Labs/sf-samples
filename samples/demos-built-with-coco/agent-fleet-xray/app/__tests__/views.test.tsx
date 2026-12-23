import { describe, expect, it } from 'vitest';
import { renderToString } from 'react-dom/server';
import { HowItWorks, NODES, EDGES, layout, STEPS } from '@/components/demo';
import { FINDINGS_SQL, SPOT_CHECK_SQL, LANES } from '@/lib/domain';
import { POST } from '@/app/api/classify/route';

const fleet = Array.from({ length: 200 }, (_, k) => ({
  ENSEMBLE_ID: 'e' + String(k + 1).padStart(3, '0'), NAME: 'x', JOB: 'j', OWNER_ID: 'h' + (1 + (k % 4)), LANE: LANES[k % 4],
  SESSIONS: 8, SUPERVISED_SESSIONS: 6, MESSAGES_SENT: 20 + k, UNREVIEWED_RESTRICTED_SESSIONS: k % 9 === 0 ? 1 : 0,
}));

describe('fleet map', () => {
  it('places every ensemble in both views, inside the frame and below the researchers', () => {
    for (const untangled of [false, true]) {
      const pos = layout(fleet, untangled);
      expect(Object.keys(pos)).toHaveLength(200);
      for (const p of Object.values(pos)) { expect(p.x).toBeGreaterThan(0); expect(p.x).toBeLessThan(1100); expect(p.y).toBeGreaterThan(40); expect(p.y).toBeLessThan(620); }
    }
  });
  it('untangled lanes never overlap the restricted tables on the right', () => {
    const pos = layout(fleet, true);
    expect(Math.max(...Object.values(pos).map((p) => p.x + p.r))).toBeLessThan(1100 - 196);
  });
  it('how it works names the real objects and every edge has a known node', () => {
    const html = renderToString(<HowItWorks />);
    for (const n of ['UNREVIEWED_RESTRICTED_READ', 'ENSEMBLE_OVERSIGHT', 'AI_CLASSIFY', 'DATA_ACCESS']) expect(html).toContain(n);
    const ids = new Set(NODES.map((n) => n.id));
    for (const e of EDGES) { expect(ids.has(e[0])).toBe(true); expect(ids.has(e[1])).toBe(true); }
  });
  it('the story is 4-6 steps, outcome first and how it works last', () => {
    expect(STEPS.length).toBeGreaterThanOrEqual(4); expect(STEPS.length).toBeLessThanOrEqual(6);
    expect(STEPS[0].id).toBe('outcome'); expect(STEPS[STEPS.length - 1].id).toBe('how');
  });
  it('the spot check and the findings read the same dynamic table', () => {
    expect(FINDINGS_SQL).toContain('UNREVIEWED_RESTRICTED_READ'); expect(SPOT_CHECK_SQL).toContain('UNREVIEWED_RESTRICTED_READ');
  });
});

describe('classify route', () => {
  it('rejects an empty description without calling the model', async () => {
    const res = await POST(new Request('http://x/api/classify', { method: 'POST', body: JSON.stringify({ description: '  ' }) }));
    expect(res.status).toBe(400);
  });
});
