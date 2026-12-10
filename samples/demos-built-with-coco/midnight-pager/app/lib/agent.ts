/**
 * Runs the Strands Harness agent (../src/pager.py) as a child process. Server code only.
 * The app passes no user input to the agent: the prompt and tools are fixed in pager.py.
 */
import { spawn, type ChildProcess } from 'node:child_process';
import path from 'node:path';

export const DEMO_ROOT = path.resolve(process.cwd(), '..');
const PYTHON = process.env.PYTHON ?? 'python3';

type Lock = { busy: boolean };
const g = globalThis as typeof globalThis & { agentLock?: Lock };
export const lock: Lock = (g.agentLock ??= { busy: false });

export function startPython(script: 'pager.py', args: string[] = []): ChildProcess {
  return spawn(PYTHON, [path.join(DEMO_ROOT, 'src', script), ...args], {
    cwd: DEMO_ROOT,
    env: process.env,
    stdio: ['ignore', 'pipe', 'pipe'],
  });
}

/** Keeps only the JSON event lines the agent prints with --jsonl; drops library log noise. */
export function eventLines(chunk: string, carry: { rest: string }): string[] {
  const parts = (carry.rest + chunk).split('\n');
  carry.rest = parts.pop() ?? '';
  return parts.filter((l) => {
    if (!l.startsWith('{')) return false;
    try { const t = JSON.parse(l).type; return t === 'tool' || t === 'done' || t === 'error'; } catch { return false; }
  });
}
