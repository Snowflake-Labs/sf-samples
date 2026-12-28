'use client';
// Story shell: a numbered narrative rail (the guided tour is the layout) beside one stage.
// Steps are keyboard-driven (left/right or j/k) and the current step is kept in the URL (?step=id),
// so a link or a recording can open any step directly.
import { useCallback, useEffect, useState, type CSSProperties, type ReactNode } from 'react';
import { ArchButton, ArchMap, ArchOverlay, ArchStrip, type Arch } from './arch';
import { Presenter, useTourMode, type Tour } from './tour';

export type Step = { id: string; title: string; body: string };

export function useStep(steps: Step[]) {
  const [i, setI] = useState(0);
  useEffect(() => {
    const id = new URLSearchParams(window.location.search).get('step');
    const k = steps.findIndex((s) => s.id === id);
    if (k >= 0) setI(k);
  }, [steps]);
  const go = useCallback((k: number) => {
    const n = Math.max(0, Math.min(steps.length - 1, k));
    setI(n);
    const u = new URL(window.location.href);
    u.searchParams.set('step', steps[n].id);
    window.history.replaceState(null, '', u);
  }, [steps]);
  useEffect(() => {
    const on = (e: KeyboardEvent) => {
      const t = e.target as HTMLElement | null;
      // Arrow keys on a slider (before/after handle, range inputs) move the slider, not the story.
      if (e.metaKey || e.ctrlKey || e.altKey || (t && (/INPUT|TEXTAREA|SELECT/.test(t.tagName) || t.closest('[role="slider"]')))) return;
      if (e.key === 'ArrowRight' || e.key === 'j') go(i + 1);
      if (e.key === 'ArrowLeft' || e.key === 'k') go(i - 1);
    };
    window.addEventListener('keydown', on);
    return () => window.removeEventListener('keydown', on);
  }, [i, go]);
  return { i, step: steps[i], go };
}

export type Theme = 'dark' | 'light';
const THEME_EVT = 'stage:theme';
/** Flip the theme from anywhere (e.g. a CommandPalette action). */
export const toggleTheme = () => window.dispatchEvent(new Event(THEME_EVT));

// Theme: ?theme=light|dark wins, then the visitor's saved choice, then dark. Kept on <html> too, so overlays match.
function useTheme(): [Theme, () => void] {
  const [theme, setTheme] = useState<Theme>('dark');
  useEffect(() => {
    const q = new URLSearchParams(window.location.search).get('theme');
    const saved = window.localStorage.getItem('stage-theme');
    setTheme(q === 'light' || q === 'dark' ? q : saved === 'light' ? 'light' : 'dark');
  }, []);
  const flip = useCallback(() => setTheme((t) => { const n = t === 'dark' ? 'light' : 'dark'; window.localStorage.setItem('stage-theme', n); return n; }), []);
  useEffect(() => { window.addEventListener(THEME_EVT, flip); return () => window.removeEventListener(THEME_EVT, flip); }, [flip]);
  useEffect(() => { document.documentElement.dataset.theme = theme; }, [theme]);
  return [theme, flip];
}

// Social framing: ?frame=square (1080x1080) or ?frame=portrait (1080x1350) for LinkedIn's feed.
function useFrame(): 'square' | 'portrait' | null {
  const [f, setF] = useState<'square' | 'portrait' | null>(null);
  useEffect(() => { const q = new URLSearchParams(window.location.search).get('frame'); setF(q === 'square' || q === 'portrait' ? q : null); }, []);
  return f;
}

// With `arch`, the shell owns the rail mini-map (a button opening the architecture), the overlay (A key),
// and the overview strip under the stop-1 hero. `tour` scripts presenter mode (?tour=auto).
export function StoryShell({ kicker, title, accent, steps, i, go, hero, rail, arch, tour, children }: {
  kicker: string; title: string; accent: string; steps: Step[]; i: number; go: (k: number) => void;
  hero?: ReactNode; rail?: ReactNode; arch?: Arch; tour?: Tour; children: ReactNode;
}) {
  const lit = arch?.active[steps[i].id];
  const [theme, flipTheme] = useTheme();
  const frame = useFrame();
  const presenting = useTourMode();
  // Overlays (inspector, palette, toasts) render outside this element: give the page root the same
  // variables and accent so they match.
  useEffect(() => {
    const h = document.documentElement;
    h.classList.add('stage-scope'); h.style.setProperty('--accent-stage', accent);
    return () => { h.classList.remove('stage-scope'); h.style.removeProperty('--accent-stage'); };
  }, [accent]);
  const style = { '--accent-stage': accent } as CSSProperties;
  const overlays = (<>
    {arch && <ArchOverlay arch={arch} active={lit} stepTitle={steps[i].title} />}
    {presenting && <Presenter steps={steps} i={i} go={go} tour={tour} />}
  </>);

  if (frame) {
    return (
      <div className="stage stage-frame" data-theme={theme} data-frame={frame} style={style} data-testid="frame">
        <header className="flex items-end gap-4">
          <div className="min-w-0">
            <div className="text-[13px] font-semibold uppercase tracking-[.2em] stage-accent">{kicker}</div>
            <h1 className="mt-1 text-[34px] font-bold leading-tight tracking-tight">{title}</h1>
          </div>
          <div className="stage-glass ml-auto shrink-0 rounded-full px-3 py-1.5 text-sm font-semibold"><span className="stage-accent">{i + 1}/{steps.length}</span> · {steps[i].title}</div>
        </header>
        <main className="stage-frame-main">
          {hero}
          {arch && i === 0 && <ArchStrip strip={arch.strip} />}
          <section key={steps[i].id} className="stage-in min-h-0" data-testid={`stage-${steps[i].id}`}>{children}</section>
        </main>
        {!presenting && <p key={'c' + steps[i].id} className="stage-in stage-glass rounded-2xl px-5 py-3 text-[17px] leading-snug">{steps[i].body}</p>}
        {overlays}
      </div>
    );
  }

  return (
    <div className="stage min-h-screen" data-theme={theme} style={style}>
      <div className="mx-auto grid max-w-[1440px] gap-6 p-6 lg:grid-cols-[300px_1fr]">
        <aside className="flex flex-col lg:sticky lg:top-6 lg:h-[calc(100vh-3rem)]" data-testid="rail">
          <div className="text-[11px] font-semibold uppercase tracking-[.2em] stage-accent">{kicker}</div>
          <h1 className="mt-2 text-[26px] font-bold leading-tight tracking-tight">{title}</h1>
          {arch && <ArchButton />}
          <ol className="mt-6 space-y-1">
            {steps.map((s, k) => {
              const on = k === i;
              return (
                <li key={s.id}>
                  <button data-testid={`step-${s.id}`} onClick={() => go(k)} aria-current={on ? 'step' : undefined}
                    className={`flex w-full gap-3 rounded-xl px-3 py-2.5 text-left transition-colors ${on ? 'stage-raise' : 'border border-transparent hover:bg-white/[.03]'}`}>
                    <span className={`mt-0.5 grid h-6 w-6 shrink-0 place-items-center rounded-full text-xs font-bold ${on ? 'bg-[var(--accent-stage)] text-[#0a0c10]' : k < i ? 'border border-[var(--accent-stage)] stage-accent' : 'border border-[var(--stage-line)] stage-dim'}`}>{k + 1}</span>
                    <span className={`block truncate text-sm font-semibold ${on ? '' : 'stage-dim'}`}>{s.title}</span>
                  </button>
                </li>
              );
            })}
          </ol>
          {(arch || rail) && <div className="mt-6 space-y-3">{arch && <ArchMap arch={arch} active={lit} />}{rail}</div>}
          {/* Everything below is pinned to the bottom of the sticky rail with fixed sizes, so no control
              moves when the step changes: the body box has one height and the two buttons share the width. */}
          <div className="mt-auto pt-6">
            <p key={steps[i].id} className="stage-in h-[6.25rem] overflow-y-auto text-[13px] leading-snug stage-dim" data-testid="step-body">{steps[i].body}</p>
            <div className="mt-3 grid grid-cols-2 gap-2">
              <button className="stage-btn stage-ghost justify-center" disabled={i === 0} onClick={() => go(i - 1)}>← Back</button>
              <button className="stage-btn justify-center" disabled={i === steps.length - 1} onClick={() => go(i + 1)} data-testid="next"
                title={steps[i + 1] ? `Next: ${steps[i + 1].title}` : undefined}>{i === steps.length - 1 ? 'Done' : 'Next →'}</button>
            </div>
            <div className="mt-3 flex items-center gap-2 text-xs stage-dim">
              <span className="stage-kbd">←</span><span className="stage-kbd">→</span> step
              <span className="ml-2 stage-kbd">⌘K</span> actions
              {/* Fixed-width theme switch: the icon swaps, the box does not move. */}
              <button onClick={flipTheme} data-testid="theme-toggle" aria-label={`Switch to ${theme === 'dark' ? 'light' : 'dark'} theme`}
                title={`Switch to ${theme === 'dark' ? 'light' : 'dark'} theme`}
                className="ml-auto grid h-6 w-6 place-items-center rounded-md border border-[var(--stage-line)] hover:text-[var(--stage-text)]">
                {theme === 'dark' ? <Sun /> : <Moon />}
              </button>
              <span className="w-9 text-right tabular-nums">{i + 1} / {steps.length}</span>
            </div>
          </div>
        </aside>
        <main className="min-w-0 space-y-5">
          {hero}
          {arch && i === 0 && <ArchStrip strip={arch.strip} />}
          <section key={steps[i].id} className="stage-in" data-testid={`stage-${steps[i].id}`}>{children}</section>
        </main>
      </div>
      {overlays}
    </div>
  );
}

function Sun() {
  return <svg width="14" height="14" viewBox="0 0 16 16" aria-hidden><circle cx="8" cy="8" r="3" fill="none" stroke="currentColor" strokeWidth="1.5" /><path d="M8 1v2M8 13v2M1 8h2M13 8h2M3 3l1.4 1.4M11.6 11.6 13 13M3 13l1.4-1.4M11.6 4.4 13 3" stroke="currentColor" strokeWidth="1.5" strokeLinecap="round" /></svg>;
}
function Moon() {
  return <svg width="14" height="14" viewBox="0 0 16 16" aria-hidden><path d="M13.5 10.2A6 6 0 0 1 5.8 2.5a6 6 0 1 0 7.7 7.7z" fill="none" stroke="currentColor" strokeWidth="1.5" strokeLinejoin="round" /></svg>;
}
