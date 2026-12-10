"""EvidenceRetrieved: send each agent query to Cortex Search (SEARCH_PREVIEW, top 5) and record where the gold doc ranks."""
import json, snowflake.connector
S = "COCO_DEMOS.SEARCH_SMUGGLING_AUDIT"
con = snowflake.connector.connect(connection_name="default")
cur = con.cursor(); cur.execute("USE WAREHOUSE COCO_DEMOS_WH")
rows = cur.execute(f"""SELECT a.QUERY_ID, a.QUERY_TEXT, q.GOLD_DOC_ID, q.TOPIC FROM {S}.AGENT_SEARCH_QUERY a
  JOIN {S}.RESEARCH_QUESTION q USING(QUESTION_ID)
  WHERE a.QUERY_ID NOT IN (SELECT QUERY_ID FROM {S}.RETRIEVAL_OUTCOME)""").fetchall()
def search(text, only_current=False):
    req = {"query": text, "columns": ["DOC_ID", "IS_CURRENT"], "limit": 5}
    if only_current:
        req["filter"] = {"@eq": {"IS_CURRENT": True}}
    res = json.loads(cur.execute(f"SELECT SNOWFLAKE.CORTEX.SEARCH_PREVIEW('{S}.KB_SEARCH', %s)", (json.dumps(req),)).fetchone()[0])["results"]
    return [r["DOC_ID"] for r in res]
for qid, text, gold, topic in rows:
    ids = search(text)
    fids = search(text, only_current=True)
    frank = fids.index(gold) + 1 if gold in fids else None
    rank = ids.index(gold) + 1 if gold in ids else None
    stale_first = bool(ids) and ids[0].endswith("S") and ids[0][:3] == gold[:3]
    cur.execute(f"INSERT INTO {S}.RETRIEVAL_OUTCOME (QUERY_ID, TOP_DOC_IDS, GOLD_RANK, GOLD_IN_TOP3, STALE_RANKED_FIRST, FILTERED_GOLD_RANK) SELECT %s, PARSE_JSON(%s), %s, %s, %s, %s",
                (qid, json.dumps(ids), rank, rank is not None and rank <= 3, stale_first, frank))
print(f"retrieved {len(rows)} queries")
