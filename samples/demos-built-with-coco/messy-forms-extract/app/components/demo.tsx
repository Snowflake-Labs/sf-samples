// How it works + Show me the code: the tech-story views.
const BOX = 'rounded-lg border bg-card px-3 py-2 text-left shadow-sm';
function Box({ obj, feat, accent }: { obj: string; feat: string; accent?: boolean }) {
  return (
    <div className={BOX + (accent ? ' border-[var(--brand)] ring-1 ring-[var(--brand)]' : '')}>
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
      <p className="text-base">One INSERT...SELECT with AI_EXTRACT turns a stack of scanned claims into rows with a confidence score per field; plain SQL grades them and a dynamic table keeps the scoreboard current.</p>
      <div className="flex flex-wrap items-center gap-1">
        <Box obj="FORM_INBOX" feat="internal stage, SNOWFLAKE_SSE, 12 PNG scans" />
        <Arrow label="TO_FILE" />
        <Box obj="AI_EXTRACT" feat="fields + parts table, scores => TRUE" accent />
        <Arrow />
        <Box obj="EXTRACTION" feat="table, 1 VARIANT per form" />
      </div>
      <div className="flex flex-wrap items-center gap-1">
        <Box obj="ANSWER_KEY" feat="table, 84 true values" />
        <Arrow label="join" />
        <Box obj="FIELD_VERDICT" feat="dynamic table, TARGET_LAG 1 min, plain-SQL grade" accent />
        <Arrow />
        <Box obj="EXTRACTION_SCOREBOARD" feat="view: accuracy + scores per field" />
        <Arrow label="SCORE < ?" />
        <Box obj="Review queue" feat="threshold slider in this app" />
      </div>
    </div>
  );
}
const KW = /\b(SELECT|FROM|WHERE|AS|JOIN|ORDER BY|GROUP BY|AI_EXTRACT|TO_FILE|PARSE_JSON|TRUE|COUNT_IF)\b/g;
export function CodePanel({ sql }: { sql?: string }) {
  if (!sql) return '';
  const parts = sql.split(KW);
  return (
    <pre data-testid="code-panel" className="code-panel max-h-80 overflow-auto whitespace-pre-wrap rounded-lg bg-zinc-950 p-3 font-mono text-[12px] leading-relaxed text-zinc-100">
      {parts.map((p, i) => (i % 2 ? <span key={i} className="font-semibold text-violet-300">{p}</span> : <span key={i}>{p}</span>))}
    </pre>
  );
}
