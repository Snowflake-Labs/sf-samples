"""Midnight Pager: an incident responder built on Strands Harness, grounded in Snowflake.

  Strands Harness     the agent runtime: loop, built-in tools, subagent delegation, context management
  Snowflake + Cortex  governed finance data (read-only here), the model, and the incident record
  CoCo                where the finance data team picks up the handoff and ships the fix

Run:  python3 src/pager.py            (human-readable log)
      python3 src/pager.py --jsonl    (one JSON event per line; the app streams these)
"""
import json, pathlib, re, sys
from strands import tool
from strands.models.openai import OpenAIModel
from strands_harness import create_harness
import sf

ROOT = pathlib.Path(__file__).resolve().parent.parent
EVIDENCE = ROOT / "incident"           # ops-side evidence: logs, PR diff, Slack export, runbook
OUT = ROOT / "out"                     # the agent's written deliverables (POSTMORTEM.md)
INCIDENT_ID = "INC-2291"
MODEL = "openai-gpt-5"
MAX_ROWS = 50


def is_read_only(sql: str) -> bool:
    """One SELECT or WITH statement, nothing else. A guardrail; the role's grants are the real control."""
    body = re.sub(r"--[^\n]*|/\*.*?\*/", " ", sql, flags=re.S).strip().rstrip(";").strip()
    return bool(re.match(r"(?is)^(select|with)\b", body)) and ";" not in body


@tool
def query_snowflake(sql: str) -> str:
    """Run a read-only query against the finance schema COCO_DEMOS.MIDNIGHT_PAGER.

    Tables: RAW_ORDERS(ORDER_ID, ORDER_DATE, CURRENCY, AMOUNT, REGION),
    FX_RATES(RATE_DATE, CURRENCY, USD_RATE, LOADED_AT),
    FCT_REVENUE(ORDER_DATE, REGION, ORDERS, REVENUE_USD).

    Args:
        sql: A single SELECT or WITH statement in Snowflake SQL.
    """
    if not is_read_only(sql):
        return "refused: read-only, a single SELECT/WITH statement only"
    con = sf.connect()
    try:
        cur = con.cursor()
        cur.execute(sql)
        return json.dumps({"columns": [c[0] for c in cur.description], "rows": cur.fetchmany(MAX_ROWS)}, default=str)
    except Exception as e:
        return f"error: {e}"
    finally:
        con.close()


def _insert(sql: str, binds: tuple) -> None:
    con = sf.connect()
    try:
        con.cursor().execute(sql, binds)
    finally:
        con.close()


@tool
def post_status_update(message: str, severity: str = "P1") -> str:
    """Post a stakeholder status update for the incident (stored in INCIDENT_STATUS).

    Args:
        message: Plain-English update: what we know, impact, next step, next update time.
        severity: Incident severity, e.g. P1.
    """
    _insert(f"INSERT INTO {sf.SCHEMA}.INCIDENT_STATUS (INCIDENT, SEVERITY, MESSAGE) VALUES (%s, %s, %s)",
            (INCIDENT_ID, severity, message))
    return "posted"


@tool
def open_data_team_handoff(title: str, root_cause: str, evidence_sql: str, requested_fix: str) -> str:
    """Hand the confirmed issue to the finance data team (stored in DATA_TEAM_HANDOFFS). They fix it in CoCo.

    Args:
        title: One-line summary.
        root_cause: Confirmed root cause with the numbers that prove it.
        evidence_sql: The SQL that reproduces the problem, so the team can verify it in seconds.
        requested_fix: What needs to change (behavior, not code), plus how to verify the backfill.
    """
    _insert(f"INSERT INTO {sf.SCHEMA}.DATA_TEAM_HANDOFFS (INCIDENT, TITLE, ROOT_CAUSE, EVIDENCE_SQL, REQUESTED_FIX) "
            "VALUES (%s, %s, %s, %s, %s)", (INCIDENT_ID, title, root_cause, evidence_sql, requested_fix))
    return "handoff opened for the finance data team"


TOOLS = [query_snowflake, post_status_update, open_data_team_handoff]
BUILTIN_TOOLS = ["shell", "read", "write", "subagent"]

INSTRUCTIONS = f"""You are Midnight Pager, the incident responder for the finance analytics platform.
Incident {INCIDENT_ID} just paged: the exec revenue dashboard shows revenue down 38% day-over-day,
and the board pre-read goes out at 10:00. Ops evidence is in {EVIDENCE} (ops/ for pipeline logs and the vendor status page, dbt/, slack/, RUNBOOK.md).
The finance data lives in Snowflake; use query_snowflake for every number you report.
Read the runbook first and stay within its responder scope.

1. Post an initial status update quickly.
2. Decide: real revenue drop, or a data issue? Test hypotheses with evidence from the logs, the PR diff
   and Snowflake. Quantify what is missing (orders, regions, currencies, USD). Delegate one independent
   check to a subagent (e.g. reconcile RAW_ORDERS vs FCT_REVENUE by currency in Snowflake).
3. Post an update with the confirmed root cause and impact.
4. Open a data team handoff with the root cause, evidence SQL and the requested fix. Do not write code patches:
   the finance data team implements the fix in Snowflake with CoCo.
5. Write {OUT}/POSTMORTEM.md (blameless; timeline, impact, root cause, action items with owners).
Report one USD impact figure and say which FX rates it uses. Finish with a section headed
"CFO summary" of exactly 3 sentences."""


def make_agent(callback_handler=None):
    model = OpenAIModel(client_args={"api_key": sf.cortex_api_key(), "base_url": sf.cortex_base_url()},
                        model_id=MODEL, params={"max_completion_tokens": 8000})
    return create_harness(model=model, instructions=INSTRUCTIONS, tools=TOOLS, builtin_tools=BUILTIN_TOOLS,
                          session=False, memory=False, skills=False, callback_handler=callback_handler)


def main(jsonl: bool) -> None:
    OUT.mkdir(exist_ok=True)
    events = sys.stdout
    if jsonl:
        # Subagents print streamed model text to stdout; keep stdout for events only.
        sys.stdout = sys.stderr

    def emit(ev: dict) -> None:
        line = json.dumps(ev, default=str) if jsonl else f"  -> {ev.get('name')}: {json.dumps(ev.get('input'))[:140]}"
        events.write(line + "\n"); events.flush()

    def on_event(**kw):
        msg = kw.get("message")
        if msg and msg["role"] == "assistant":
            for b in msg["content"]:
                if "toolUse" in b:
                    emit({"type": "tool", "name": b["toolUse"]["name"], "input": b["toolUse"]["input"]})

    try:
        text = str(make_agent(on_event)(f"PagerDuty: {INCIDENT_ID} revenue_dod -38.4%. You're the responder. Go."))
        if jsonl: emit({"type": "done", "text": text})
        else: events.write(f"\n=== FINAL ===\n{text}\n")
    except Exception as e:
        if jsonl: emit({"type": "error", "text": str(e)})
        else: events.write(f"error: {e}\n")
        sys.exit(1)


if __name__ == "__main__":
    main("--jsonl" in sys.argv)
