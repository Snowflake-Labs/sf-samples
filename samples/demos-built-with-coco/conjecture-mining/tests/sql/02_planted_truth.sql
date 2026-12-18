-- the three planted drivers correlate in the right direction; the red herring SULF9 does not
SELECT IFF(COUNT_IF((GENE='ORX2' AND R>0.3) OR (GENE='TMB4' AND R<-0.3) OR (GENE='HOLB' AND R>0.3))=3 AND COUNT_IF(GENE='SULF9' AND ABS(R)<0.15)=1,'PASS','FAIL') FROM COCO_DEMOS.CONJECTURE_MINING.GENE_CORRELATION;
