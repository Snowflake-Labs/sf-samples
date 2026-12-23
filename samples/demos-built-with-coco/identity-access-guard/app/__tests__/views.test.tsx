import { describe, expect, it } from 'vitest';
import { renderToString } from 'react-dom/server';
import { HowItWorks, NODES, STEPS, short } from '@/components/demo';
import { StoryShell } from '@/components/stage/shell';
describe('views', () => {
  it('How it works names the real objects', () => {
    const html = renderToString(<HowItWorks />);
    for (const n of ['ACCESS_GRANTS', 'AI_CLASSIFY', 'ACCESS_FINDINGS', 'REMEDIATE_GRANT', 'AUDIT_LOG', 'AUDIT_CHAIN_CHECK', 'ACCESS_RISK_BOARD']) expect(html).toContain(n);
    expect(NODES.find((n) => n.kind === 'app')?.label).toBe('This app');
  });
  it('story shell renders the steps in the rail', () => {
    const html = renderToString(<StoryShell kicker="k" title="t" accent="#facc15" steps={STEPS} i={0} go={() => {}}><p>stage-x</p></StoryShell>);
    for (const s of STEPS) expect(html).toContain(`step-${s.id}`);
    expect(STEPS[0].id).toBe('outcome'); expect(STEPS.at(-1)!.id).toBe('how');
  });
  it('short hash helper', () => { expect(short('abcdef0123456789')).toBe('abcdef…6789'); expect(short('GENESIS')).toBe('GENESIS'); });
});
