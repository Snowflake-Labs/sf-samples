// How it works + Show me the code: the tech-story views (rendered server- and client-side).
const BOX = 'rounded-lg border bg-card px-3 py-2 text-left shadow-sm';
function Box({ obj, feat, accent }: { obj: string; feat: string; accent?: boolean }) {
  return (
    <div className={BOX + (accent ? ' border-[var(--brand)]' : '')}>
      <div className="font-mono text-[13px] font-semibold">{obj}</div>
      <div className="text-xs text-muted-foreground">{feat}</div>
    </div>
  );
}
const Arrow = ({ label }: { label?: string }) => (
  <div className="flex flex-col items-center justify-center px-1 text-muted-foreground">
    <svg width="34" height="14" viewBox="0 0 34 14" aria-hidden><path d="M0 7h28M22 1l7 6-7 6" fill="none" stroke="currentColor" strokeWidth="2" /></svg>
    {label && <span className="text-[10px]">{label}</span>}
  </div>
);
export function HowItWorks() {
  return (
    <div data-testid="how-it-works" className="space-y-4">
      <p className="text-sm">One AI_COMPLETE call writes the agent&apos;s search query, one AI_FILTER call audits it, and one Cortex Search filter decides which edition the agent reads.</p>
      <div className="flex flex-wrap items-center gap-1">
        <Box obj="RESEARCH_QUESTION" feat="table, 16 questions" />
        <Arrow label="prompt" />
        <Box obj="AI_COMPLETE" feat="claude-haiku-5-5, JSON {guess, query}" accent />
        <Arrow />
        <Box obj="AGENT_SEARCH_QUERY" feat="table, 2 strategies" />
        <Arrow label="audit" />
        <Box obj="AI_FILTER" feat="does the query smuggle an answer?" accent />
      </div>
      <div className="flex flex-wrap items-center gap-1">
        <Box obj="KB_DOCUMENT" feat="table, 2021 + 2026 editions" />
        <Arrow />
        <Box obj="KB_SEARCH" feat="Cortex Search service, filter IS_CURRENT" accent />
        <Arrow label="top 1" />
        <Box obj="RETRIEVAL_OUTCOME" feat="table, gold rank" />
        <Arrow />
        <Box obj="SMUGGLING_SCOREBOARD" feat="dynamic table, TARGET_LAG 1 min" />
      </div>
    </div>
  );
}
const KW = /\b(SELECT|FROM|WITH|AS|JOIN|USING|WHERE|ORDER BY|UNION ALL|AI_COMPLETE|AI_FILTER|PROMPT|SNOWFLAKE\.CORTEX\.SEARCH_PREVIEW|TRIM)\b/g;
export function CodePanel({ sql }: { sql?: string }) {
  if (!sql) return '';
  const parts = sql.split(KW);
  return (
    <pre data-testid="code-panel" className="code-panel max-h-80 overflow-auto whitespace-pre-wrap rounded-lg bg-zinc-950 p-3 font-mono text-[12px] leading-relaxed text-zinc-100">
      {parts.map((p, i) => (i % 2 ? <span key={i} className="font-semibold text-violet-300">{p}</span> : <span key={i}>{p}</span>))}
    </pre>
  );
}
