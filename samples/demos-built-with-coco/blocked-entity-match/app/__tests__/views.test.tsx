import { describe, expect, it } from 'vitest';
import { renderToString } from 'react-dom/server';
import { HowItWorks, NODES } from '@/components/demo';
import { StoryShell } from '@/components/stage/shell';

describe('views', () => {
  it('How it works names the real objects', () => {
    const html = renderToString(<HowItWorks />);
    for (const n of ['PARTY_RECORD', 'AI_EMBED', 'RECORD_EMBEDDING', 'PAIR_SIMILARITY', 'CANDIDATE_PAIR', 'AI_FILTER', 'MATCH_DECISION', 'MATCH_SCOREBOARD']) expect(html).toContain(n);
    expect(NODES.filter((n) => n.kind === 'app').length).toBe(1);
  });
  it('story shell renders every step in the rail and only the current one on stage', () => {
    const steps = [{ id: 'a', title: 'First', body: 'one' }, { id: 'b', title: 'Second', body: 'two' }];
    const html = renderToString(<StoryShell kicker="k" title="t" accent="#fb7185" steps={steps} i={1} go={() => {}}><p>stage-b</p></StoryShell>);
    expect(html).toContain('step-a'); expect(html).toContain('step-b'); expect(html).toContain('stage-b'); expect(html).not.toContain('>one<');
  });
});
