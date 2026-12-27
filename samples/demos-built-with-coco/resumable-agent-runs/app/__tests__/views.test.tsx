import { describe, expect, it } from 'vitest';
import { renderToString } from 'react-dom/server';
import { HowItWorks, NODES } from '@/components/demo';
import { StoryShell } from '@/components/stage/shell';
import { subsetRepeats } from '@/lib/domain';

describe('views', () => {
  it('How it works names the real objects', () => {
    const html = renderToString(<HowItWorks />);
    for (const n of ['REFUND_TICKET', 'EXECUTE_STEP', 'AI_CLASSIFY', 'TOOL_EFFECT', 'PLAYBOOK_STEP', 'REDACT_SECRETS', 'RUN_JOURNAL', 'RUN_STATE', 'RESUME_RUN', 'RECOVERY_SCOREBOARD']) expect(html).toContain(n);
    expect(NODES.filter((n) => n.kind === 'app').length).toBe(1);
  });
  it('story shell renders every step in the rail and only the current one on stage', () => {
    const steps = [{ id: 'a', title: 'First', body: 'one' }, { id: 'b', title: 'Second', body: 'two' }];
    const html = renderToString(<StoryShell kicker="k" title="t" accent="#a3e635" steps={steps} i={1} go={() => {}}><p>stage-b</p></StoryShell>);
    expect(html).toContain('step-a'); expect(html).toContain('step-b'); expect(html).toContain('stage-b'); expect(html).not.toContain('>one<');
  });
  it('subsetRepeats applies the scoreboard rule to a subset', () => {
    const c = [{ RUN_ID: 'R01', LANE: 'ATTEMPT1', R: 1, A: 1, M: 1 }, { RUN_ID: 'R01', LANE: 'RESTART', R: 1, A: 1, M: 1 }, { RUN_ID: 'R01', LANE: 'JOURNAL', R: 0, A: 0, M: 0 },
      { RUN_ID: 'R02', LANE: 'ATTEMPT1', R: 0, A: 0, M: 0 }, { RUN_ID: 'R02', LANE: 'RESTART', R: 1, A: 1, M: 1 }];
    expect(subsetRepeats(c, new Set(['R01', 'R02']), 'RESTART')).toEqual({ refunds: 1, approvals: 1, modelCalls: 1 });
    expect(subsetRepeats(c, new Set(['R01']), 'JOURNAL')).toEqual({ refunds: 0, approvals: 0, modelCalls: 0 });
  });
});
