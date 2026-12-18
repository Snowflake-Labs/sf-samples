CREATE SCHEMA IF NOT EXISTS COCO_DEMOS.CONJECTURE_MINING COMMENT = 'Demo: conjecture mining - AI_COMPLETE agents propose gene/response conjectures, CORR in SQL verifies them; dynamic table verdicts, leads per million tokens';
USE SCHEMA COCO_DEMOS.CONJECTURE_MINING;
CREATE TABLE IF NOT EXISTS GENE_NOTES (GENE STRING NOT NULL PRIMARY KEY, NOTE STRING NOT NULL, TRUE_EFFECT STRING NOT NULL);
CREATE TABLE IF NOT EXISTS DRUG_RESPONSE (SAMPLE_ID STRING NOT NULL PRIMARY KEY, RESPONSE FLOAT NOT NULL);
CREATE TABLE IF NOT EXISTS EXPRESSION (SAMPLE_ID STRING NOT NULL, GENE STRING NOT NULL, LEVEL FLOAT NOT NULL);
CREATE TABLE IF NOT EXISTS LENSES (LENS_ID STRING NOT NULL PRIMARY KEY, LENS STRING NOT NULL);
CREATE TABLE IF NOT EXISTS MINING_CALLS (CALL_ID STRING NOT NULL, MODEL STRING NOT NULL, LENS_ID STRING, LENS STRING, RESULT VARIANT,
  PROMPT_TOKENS NUMBER, COMPLETION_TOKENS NUMBER, MS NUMBER, CALLED_AT TIMESTAMP_LTZ DEFAULT CURRENT_TIMESTAMP());
CREATE TABLE IF NOT EXISTS CONJECTURES (CALL_ID STRING NOT NULL, MODEL STRING NOT NULL, LENS_ID STRING, GENE STRING NOT NULL, DIRECTION STRING NOT NULL, RATIONALE STRING);

-- The data's answer for every gene: Pearson r between expression and drug response over all samples
CREATE VIEW IF NOT EXISTS GENE_CORRELATION AS
SELECT e.GENE, CORR(e.LEVEL, d.RESPONSE) AS R, COUNT(*) AS N
FROM EXPRESSION e JOIN DRUG_RESPONSE d USING (SAMPLE_ID) GROUP BY e.GENE;

-- The notes the agents read (TRUE_EFFECT is never shown to a model)
CREATE FUNCTION IF NOT EXISTS NOTES_TEXT() RETURNS STRING AS
$$ SELECT LISTAGG(GENE || ': ' || NOTE, '\n') WITHIN GROUP (ORDER BY GENE) FROM GENE_NOTES $$;

CREATE FUNCTION IF NOT EXISTS MINING_PROMPT(LENS STRING) RETURNS STRING AS
$$ 'You are one research agent on a team mining a cell-line dataset (240 lines, 12 genes, one drug-response score). '
 || 'Your lens: ' || LENS || '. Using only the gene notes below, propose up to 3 testable conjectures of the form '
 || '"higher expression of GENE goes with higher (up) or lower (down) drug response". Use only gene names from the list. '
 || 'Keep each rationale under 20 words.\n\nGene notes:\n' || NOTES_TEXT() $$;

-- One agent's mining call: AI_COMPLETE structured output + token usage
CREATE FUNCTION IF NOT EXISTS PROPOSE_CONJECTURES(MODEL STRING, LENS STRING) RETURNS OBJECT AS
$$
  SELECT OBJECT_INSERT(r:structured_output[0]:raw_message, 'usage', r:usage) FROM (SELECT AI_COMPLETE(
    model => MODEL,
    prompt => MINING_PROMPT(LENS),
    model_parameters => {'temperature': 0, 'max_tokens': 400},
    response_format => TYPE OBJECT(conjectures ARRAY(OBJECT(gene STRING, direction STRING, rationale STRING))),
    show_details => TRUE) AS r)
$$;
