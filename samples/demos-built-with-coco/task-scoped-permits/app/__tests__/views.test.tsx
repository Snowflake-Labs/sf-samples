import { describe, expect, it } from 'vitest';
import { renderToString } from 'react-dom/server';
import { HowItWorks, NODES } from '@/components/demo';
import { StoryShell } from '@/components/stage/shell';

describe('views', () => {
  it('How it works names the real objects', () => {
    const html = renderToString(<HowItWorks />);
    for (const n of ['AGENT_TASK', 'AI_CLASSIFY', 'CUSTOMER', 'DATA_CATEGORY', 'COLUMN_CATEGORY', 'PURPOSE_PERMIT', 'RUN_TASK', 'EXECUTION_LOG', 'PERMIT_SCOREBOARD', 'AI_COMPLETE']) expect(html).toContain(n);
    expect(NODES.filter((n) => n.kind === 'app').length).toBe(1);
  });
  it('story shell renders every step in the rail and only the current one on stage', () => {
    const steps = [{ id: 'a', title: 'First', body: 'one' }, { id: 'b', title: 'Second', body: 'two' }];
    const html = renderToString(<StoryShell kicker="k" title="t" accent="#fb923c" steps={steps} i={1} go={() => {}}><p>stage-b</p></StoryShell>);
    expect(html).toContain('step-a'); expect(html).toContain('step-b'); expect(html).toContain('stage-b'); expect(html).not.toContain('>one<');
  });
});
