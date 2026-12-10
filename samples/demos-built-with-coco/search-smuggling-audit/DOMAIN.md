# Domain: Search Smuggling Audit

## Bounded context
**Retrieval query audit** for research agents. A research agent turns a *question* into a *search query*,
retrieves *evidence* from a *knowledge base*, then answers. "Search smuggling" happens when the agent bakes
its *expected answer* into the query, so retrieval returns documents that agree with the guess instead of the
current truth. This context audits the queries, not the answers.

## Ubiquitous language
| Term | Meaning |
|---|---|
| Knowledge base (KB) | The set of documents an agent may search (`KB_DOCUMENT`). |
| Current document | The authoritative, up-to-date doc that answers a question (`IS_CURRENT = TRUE`). |
| Stale document | An outdated doc, old FAQ or forum post that states the commonly assumed (wrong) value. |
| Question | A user research question with a known gold (current) document (`RESEARCH_QUESTION`). |
| Query strategy | How the agent writes its query: `ANSWER_FIRST` (draft a hypothesis, search for it) or `EVIDENCE_FIRST` (only question terms). |
| Search query | The text an agent sends to the search service (`AGENT_SEARCH_QUERY`). |
| Smuggled query | A query that asserts a specific guessed answer value. Judged by AI_FILTER. |
| Retrieval outcome | Whether the gold current doc appears in the top-k results, and whether a stale doc outranks it (`RETRIEVAL_OUTCOME`). |
| Scoreboard | Hit rate and stale-first rate per strategy (`SMUGGLING_SCOREBOARD`, dynamic table). |

## Entities / value objects / aggregates
- **KbDocument** (entity): doc_id, topic, title, body, is_current.
- **ResearchQuestion** (aggregate root): question_id, topic, question, gold_doc_id.
- **AgentSearchQuery** (entity, child of question): question_id, strategy, query_text, is_smuggled (value object: Verdict).
- **RetrievalOutcome** (value object): rank of gold doc, gold_in_top_k, stale_ranked_first.

## Domain events
- `QueryWritten` (row inserted into AGENT_SEARCH_QUERY by AI_COMPLETE)
- `QueryAudited` (is_smuggled set by AI_FILTER)
- `EvidenceRetrieved` (rows in RETRIEVAL_OUTCOME from Cortex Search)
- `ScoreboardRefreshed` (dynamic table refresh)

## Mapping to Snowflake (schema COCO_DEMOS.SEARCH_SMUGGLING_AUDIT)
| Domain | Object |
|---|---|
| KbDocument | table `KB_DOCUMENT` |
| Knowledge base search | Cortex Search service `KB_SEARCH` |
| ResearchQuestion | table `RESEARCH_QUESTION` |
| AgentSearchQuery | table `AGENT_SEARCH_QUERY` (AI_COMPLETE writes, AI_FILTER audits) |
| RetrievalOutcome | table `RETRIEVAL_OUTCOME` (filled by procedure `RUN_RETRIEVAL`) |
| Scoreboard | dynamic table `SMUGGLING_SCOREBOARD` |
