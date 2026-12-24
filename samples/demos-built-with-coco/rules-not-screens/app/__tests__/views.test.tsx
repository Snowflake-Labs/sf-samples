import { describe, expect, it } from 'vitest';
import { renderToString } from 'react-dom/server';
import { HowItWorks, NODES, STEPS } from '@/components/demo';
import { StoryShell } from '@/components/stage/shell';
describe('views', () => {
  it('How it works names the real objects', () => {
    const html = renderToString(<HowItWorks />);
    for (const n of ['ORDERS', 'REVENUE_RULES', 'AI_COMPLETE', 'IS_SAFE_SELECT', 'ATTEMPTS', 'SCOREBOARD']) expect(html).toContain(n);
    expect(NODES.find((n) => n.kind === 'app')?.label).toBe('This app');
  });
  it('story shell renders the steps in the rail', () => {
    const html = renderToString(<StoryShell kicker="k" title="t" accent="#f97316" steps={STEPS} i={0} go={() => {}}><p>x</p></StoryShell>);
    for (const s of STEPS) expect(html).toContain(`step-${s.id}`);
    expect(STEPS[0].id).toBe('outcome'); expect(STEPS.at(-1)!.id).toBe('how');
  });
});
