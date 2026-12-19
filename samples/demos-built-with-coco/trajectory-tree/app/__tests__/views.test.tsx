import { describe, expect, it } from 'vitest';
import { renderToString } from 'react-dom/server';
import { ACCENT, HowItWorks, indent, k, STEPS } from '@/components/demo';
import { StoryShell } from '@/components/stage/shell';
import { splitNdjson } from '@/lib/ndjson';
describe('views', () => {
  it('How it works names the real objects', () => {
    const html = renderToString(<HowItWorks />);
    for (const x of ['TRAJECTORY_STEP', 'STEP_LINEAGE', 'STEP_BUCKET', 'RUN_TOKEN_LEDGER', 'AI_CLASSIFY', 'ERROR_CAUSE', 'RETRY_POLICY_SAVINGS']) expect(html).toContain(x);
    expect((html.match(/marker-end="url\(#/g) ?? []).length).toBeGreaterThan(5);
  });
  it('story shell renders every step', () => {
    const html = renderToString(<StoryShell kicker="k" title="t" accent={ACCENT} steps={STEPS} i={1} go={() => {}}><p>stage-tree</p></StoryShell>);
    for (const s of STEPS) expect(html).toContain(`step-${s.id}`);
    expect(html).toContain('stage-tree');
    expect(STEPS[0].id).toBe('outcome'); expect(STEPS.at(-1)!.id).toBe('how');
  });
  it('accent is never Snowflake Blue', () => { expect(ACCENT.toLowerCase()).not.toBe('#29b5e8'); });
  it('helpers: compact token counts and capped indentation', () => {
    expect(k(358400)).toBe('358K'); expect(k(950)).toBe('950'); expect(indent(3)).toBe(42); expect(indent(40)).toBe(168);
  });
  it('ndjson splits complete lines', () => { expect(splitNdjson('{"a":1}\n{"b"')).toEqual({ events: [{ a: 1 }], rest: '{"b"' }); });
});
