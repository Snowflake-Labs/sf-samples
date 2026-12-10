import { describe, expect, it } from 'vitest';
import { renderToString } from 'react-dom/server';
import { HowItWorks } from '@/components/how-it-works';
import { CodePanel } from '@/components/code-panel';
import Page, { shortPath } from '@/app/page';

describe('story views render', () => {
  it('How it works shows the real pieces', () => {
    const html = renderToString(<HowItWorks />);
    for (const n of ['Strands Harness', 'query_snowflake', 'Cortex REST API', 'INCIDENT_STATUS', 'DATA_TEAM_HANDOFFS', 'CoCo']) expect(html).toContain(n);
  });
  it('code panel escapes agent-written SQL', () => {
    const html = renderToString(<CodePanel title="t" code={"SELECT '<img src=x onerror=alert(1)>'"} />);
    expect(html).not.toContain('<img');
    expect(html).toContain('&lt;img');
  });
  it('the page renders its controls and the agent code', () => {
    const html = renderToString(<Page />);
    for (const id of ['page-btn', 'reset-btn', 'how-it-works', 'built-with', 'tour']) expect(html).toContain(id);
    expect(html).toContain('create_harness');
  });
  it('shows agent file paths relative to the demo folder', () => {
    expect(shortPath('/home/me/sf-samples/samples/demos-built-with-coco/midnight-pager/incident/RUNBOOK.md')).toBe('incident/RUNBOOK.md');
    expect(shortPath('/x/midnight-pager/out/POSTMORTEM.md')).toBe('out/POSTMORTEM.md');
    expect(shortPath("ls -la /home/me/midnight-pager/incident/ops && ls -la /home/me/midnight-pager/incident")).toBe('ls -la incident/ops && ls -la incident');
    expect(shortPath('Logs: /a/b/incident/ops/orchestrator.txt and /a/b/out/POSTMORTEM.md')).toBe('Logs: incident/ops/orchestrator.txt and out/POSTMORTEM.md');
    expect(shortPath('SELECT 1 FROM t WHERE a/b = 2')).toBe('SELECT 1 FROM t WHERE a/b = 2');
  });
});
