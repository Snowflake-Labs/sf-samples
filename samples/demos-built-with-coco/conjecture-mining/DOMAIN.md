# Domain: Conjecture mining

**Bounded context:** an AI "agent team" proposes testable conjectures about a dataset; the data, not the model, decides which ones become leads. We measure how many confirmed leads each model produces per million tokens.

## Ubiquitous language
| Term | Meaning |
| --- | --- |
| Sample | One measured cell line: expression levels of 12 genes plus its drug response (synthetic). |
| Gene note | A short literature-style note about a gene. Some notes point at real effects, some are red herrings, one real driver has a dull note. |
| Lens | The angle one agent is told to look from (e.g. "metabolism", "transport"). |
| Mining call | One model call by one agent with one lens. Has a model, tokens and latency. |
| Conjecture | A claim "expression of GENE goes UP/DOWN with drug response", with a rationale. |
| Verdict | The data's answer: Pearson r over all samples, and whether the sign matches and abs(r) >= threshold. |
| Lead | A conjecture the data confirms. Distinct genes per model count once. |
| Yield | Confirmed leads per million tokens spent. |

## Entities, value objects, aggregates
- Entity `Sample` (SAMPLE_ID) with value objects `ExpressionLevel` (gene, level) and `DrugResponse`.
- Entity `MiningCall` (CALL_ID) is the aggregate root owning its `Conjecture`s.
- Value object `Verdict` (r, n, confirmed) derived from samples; never stored by the model.
- Read model `LeadScoreboard` per model.

## Domain events
- `ConjectureProposed` (a mining call returns), `ConjectureVerified` (dynamic table refresh computes r), `LeadConfirmed`.

## Mapping to Snowflake (schema COCO_DEMOS.CONJECTURE_MINING)
| Domain | Object |
| --- | --- |
| Sample / ExpressionLevel | table `EXPRESSION`, table `DRUG_RESPONSE` |
| Gene note | table `GENE_NOTES` (incl. hidden TRUE_EFFECT for grading only) |
| Lens | table `LENSES` |
| MiningCall + Conjecture | procedure `MINE_CONJECTURES` (AI_COMPLETE structured output) -> tables `MINING_CALLS`, `CONJECTURES` |
| Verdict | view `GENE_CORRELATION` (CORR in SQL), dynamic table `CONJECTURE_VERDICTS` |
| LeadScoreboard | view `LEAD_SCOREBOARD` |
| Live proposal | function `PROPOSE_CONJECTURES(model, lens)` |
