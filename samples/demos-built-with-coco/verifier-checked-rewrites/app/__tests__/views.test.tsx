import { describe, expect, it } from 'vitest';
import { renderToString } from 'react-dom/server';
import { HowItWorks, NODES, STEPS, short } from '@/components/demo';
import { StoryShell } from '@/components/stage/shell';
describe('views', () => {
  it('How it works names the real objects', () => {
    const html = renderToString(<HowItWorks />);
    for (const n of ['ORIGINAL_QUERIES', 'AI_COMPLETE', 'REWRITE_PROPOSALS', 'CHECK_PAIR', 'VERDICTS', 'REVIEW_SCOREBOARD']) expect(html).toContain(n);
    expect(NODES.find((n) => n.kind === 'app')?.label).toBe('This app');
  });
  it('story shell renders the steps in the rail', () => {
    const html = renderToString(<StoryShell kicker="k" title="t" accent="#34d399" steps={STEPS} i={0} go={() => {}}><p>stage-x</p></StoryShell>);
    for (const s of STEPS) expect(html).toContain(`step-${s.id}`);
    expect(html).toContain('stage-x');
    expect(STEPS.length).toBeGreaterThanOrEqual(4); expect(STEPS.at(-1)!.id).toBe('how'); expect(STEPS[0].id).toBe('outcome');
  });
  it('short model names', () => { expect(short('claude-haiku-4-5')).toBe('claude-haiku-4-5'); expect(short('openai-gpt-5.4-nano')).toBe('gpt-5.4-nano'); });
});
