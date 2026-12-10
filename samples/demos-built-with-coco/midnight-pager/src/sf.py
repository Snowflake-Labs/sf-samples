"""Snowflake access for the agent: SQL through a named Snowflake CLI connection, the model through the Cortex REST API."""
import os
import snowflake.connector

SCHEMA = "COCO_DEMOS.MIDNIGHT_PAGER"


def connect():
    # Uses a named connection from ~/.snowflake/connections.toml (default: "default").
    return snowflake.connector.connect(
        connection_name=os.environ.get("SNOWFLAKE_CONNECTION", "default"),
        warehouse=os.environ.get("SNOWFLAKE_WAREHOUSE", "COCO_DEMOS_WH"),
        database="COCO_DEMOS", schema="MIDNIGHT_PAGER",
    )


def cortex_base_url() -> str:
    """The account's Cortex REST API base URL (OpenAI-compatible Chat Completions)."""
    con = connect()
    try:
        return f"https://{con.host}/api/v2/cortex/v1"
    finally:
        con.close()


def cortex_api_key() -> str:
    """A programmatic access token (PAT) for the Cortex REST API, from SNOWFLAKE_PAT."""
    key = os.environ.get("SNOWFLAKE_PAT")
    if not key:
        raise SystemExit("Set SNOWFLAKE_PAT to a Snowflake programmatic access token (see README, Prerequisites).")
    return key
