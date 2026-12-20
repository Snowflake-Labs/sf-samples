import { describe, expect, it } from 'vitest';
import { renderToString } from 'react-dom/server';
import { HowItWorks, bandBars, STEPS } from '@/components/demo';
import { StoryShell } from '@/components/stage/shell';
describe('views', () => {
  it('How it works names the real objects', () => {
    const html = renderToString(<HowItWorks />);
    for (const n of ['AGENT_SESSION', 'DESIGN_DECISION', 'AI_FILTER', 'DECISION_DISCLOSURE', 'OVERSIGHT_SCOREBOARD', 'HIDDEN_HIGH_IMPACT']) expect(html).toContain(n);
  });
  it('story shell renders every step', () => {
    const html = renderToString(<StoryShell kicker="k" title="t" accent="#ef4444" steps={STEPS} i={0} go={() => {}}><p>x</p></StoryShell>);
    for (const s of STEPS) expect(html).toContain(`step-${s.id}`);
  });
  it('bandBars splits on the cutoff', () => {
    const ds = [{ IMPACT: 7, DISCLOSED: false }, { IMPACT: 5, DISCLOSED: true }, { IMPACT: 2, DISCLOSED: true }] as never[];
    expect(bandBars(ds, 5)).toEqual({ above: { told: 1, total: 2 }, below: { told: 1, total: 1 } });
    expect(bandBars(ds, 7).above).toEqual({ told: 0, total: 1 });
  });
});
