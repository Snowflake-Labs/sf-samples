import { describe, expect, it } from 'vitest';
import { renderToString } from 'react-dom/server';
import { HowItWorks, NODES, STEPS, highlight, pct } from '@/components/demo';
import { StoryShell } from '@/components/stage/shell';
describe('views', () => {
  it('How it works names the real objects', () => {
    const html = renderToString(<HowItWorks />);
    for (const n of ['REFUND_REQUESTS', 'AI_COMPLETE', 'AGENT_DECISIONS', 'AI_FILTER', 'GATE_CHECKS', 'OUTCOMES', 'EXCEPTION_SCOREBOARD']) expect(html).toContain(n);
    expect(NODES.find((n) => n.kind === 'app')?.label).toBe('This app');
  });
  it('story shell renders the steps in the rail', () => {
    const html = renderToString(<StoryShell kicker="k" title="t" accent="#e879f9" steps={STEPS} i={0} go={() => {}}><p>stage-x</p></StoryShell>);
    for (const s of STEPS) expect(html).toContain(`step-${s.id}`);
    expect(html).toContain('stage-x'); expect(STEPS[0].id).toBe('outcome'); expect(STEPS.at(-1)!.id).toBe('how');
  });
  it('helpers', () => {
    expect(pct(13, 20)).toBe(65); expect(pct(0, 0)).toBe(0);
    expect(highlight('a.', null)).toEqual(['a.']);
    const h = highlight('A. B. C buried. D.', 'X'); expect(h[2]).toBe('[[C buried.]]'); expect(h[3]).toBe('D.');
  });
});
