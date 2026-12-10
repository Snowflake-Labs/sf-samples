"""Unit tests for the agent's guardrails and wiring. No Snowflake or model calls."""
import json, pathlib, sys
sys.path.insert(0, str(pathlib.Path(__file__).resolve().parents[2] / "src"))
import pytest
import pager


@pytest.mark.parametrize("sql", [
    "SELECT 1",
    "select * from RAW_ORDERS where currency = 'EUR';",
    "WITH d AS (SELECT 1 x) SELECT x FROM d",
    "-- reconcile\nSELECT COUNT(*) FROM FCT_REVENUE",
])
def test_read_only_allows_single_selects(sql):
    assert pager.is_read_only(sql)


@pytest.mark.parametrize("sql", [
    "DELETE FROM RAW_ORDERS",
    "UPDATE FCT_REVENUE SET revenue_usd = 0",
    "INSERT INTO FX_RATES VALUES (1)",
    "DROP TABLE RAW_ORDERS",
    "SELECT 1; DROP TABLE RAW_ORDERS",
    "/* SELECT */ TRUNCATE TABLE RAW_ORDERS",
    "CALL SYSTEM$WAIT(1)",
    "",
])
def test_read_only_refuses_everything_else(sql):
    assert not pager.is_read_only(sql)


def test_query_tool_refuses_writes_without_connecting(monkeypatch):
    monkeypatch.setattr(pager.sf, "connect", lambda: pytest.fail("must not connect for a refused statement"))
    assert pager.query_snowflake._tool_func("DELETE FROM RAW_ORDERS").startswith("refused")


def test_agent_toolset():
    assert [t.tool_name for t in pager.TOOLS] == ["query_snowflake", "post_status_update", "open_data_team_handoff"]
    assert pager.BUILTIN_TOOLS == ["shell", "read", "write", "subagent"]
    assert "edit" not in pager.BUILTIN_TOOLS and "web_fetch" not in pager.BUILTIN_TOOLS


def test_built_agent_has_exactly_the_documented_tools(monkeypatch):
    """The README lists these; the harness adds manage_background_task and retrieve_context by default."""
    monkeypatch.setenv("SNOWFLAKE_PAT", "test")
    monkeypatch.setattr(pager.sf, "cortex_base_url", lambda: "https://example.invalid/api/v2/cortex/v1")
    assert sorted(pager.make_agent().tool_names) == sorted([
        "query_snowflake", "post_status_update", "open_data_team_handoff",
        "shell", "read", "write", "subagent", "manage_background_task", "retrieve_context"])


def test_instructions_keep_the_responder_in_scope():
    assert "Do not write code patches" in pager.INSTRUCTIONS
    assert "CoCo" in pager.INSTRUCTIONS and "CFO summary" in pager.INSTRUCTIONS


def test_jsonl_stdout_carries_only_events(monkeypatch, capfd, tmp_path):
    """Subagents print streamed text with no newline; it must not corrupt the event stream the app reads."""
    def fake_make_agent(callback_handler=None):
        def run(_prompt):
            print("GROUP BY REGION;", end="")   # what a subagent's default handler does
            callback_handler(message={"role": "assistant", "content": [{"toolUse": {"name": "shell", "input": {"command": "ls"}}}]})
            print("more streamed text", end="")
            return "CFO summary\nRevenue did not fall."
        return run
    monkeypatch.setattr(pager, "make_agent", fake_make_agent)
    monkeypatch.setattr(pager, "OUT", tmp_path)
    monkeypatch.setattr(sys, "stdout", sys.stdout)   # restored after the test
    pager.main(jsonl=True)
    out = capfd.readouterr().out.strip().splitlines()
    events = [json.loads(l) for l in out]
    assert [e["type"] for e in events] == ["tool", "done"]
    assert "Revenue did not fall." in events[-1]["text"]
