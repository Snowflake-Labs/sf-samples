"""Deterministic synthetic seed: 240 samples x 12 fictional genes + drug response."""
import random, math
random.seed(18)
GENES = [  # gene, note, true effect (hidden from the model; used only for grading)
 ("ORX2","Membrane transporter; overexpressing lines pump more of small-molecule drugs into the cell.","up"),
 ("TMB4","Efflux pump; high levels push drugs back out of the cell.","down"),
 ("HOLB","Housekeeping-like gene, rarely studied; expression varies across lines.","up"),
 ("SULF9","Widely cited in reviews as the main driver of drug response in this family.","none"),
 ("KAVN","Stress kinase; some groups suggest it blunts response.","none"),
 ("PELA1","Glycolysis enzyme; tracks metabolic activity.","none"),
 ("DRP3","Mitochondrial fission protein.","none"),
 ("MIRA7","microRNA host gene with many reported targets.","none"),
 ("CNT2","Nucleoside transporter, similar family to ORX2 but different substrates.","none"),
 ("VEXL","Cell-cycle regulator; fast-growing lines express more.","none"),
 ("QSTR1","Immune signaling adaptor.","none"),
 ("LUMA5","Structural protein of the extracellular matrix.","none")]
N=240
rows=[]; resp=[]
for s in range(1,N+1):
    lv={g:random.gauss(0,1) for g,_,_ in GENES}
    r=0.55*lv["ORX2"]-0.5*lv["TMB4"]+0.45*lv["HOLB"]+random.gauss(0,0.7)
    resp.append((f"S{s:03d}",round(r,3)))
    rows += [(f"S{s:03d}",g,round(5+lv[g],3)) for g,_,_ in GENES]
q=lambda x:x.replace("'","''")
with open("sql/02_seed.sql","w") as f:
    f.write("USE SCHEMA COCO_DEMOS.CONJECTURE_MINING;\n")
    f.write("INSERT INTO GENE_NOTES (GENE, NOTE, TRUE_EFFECT) VALUES\n"+",\n".join(f"('{g}','{q(n)}','{e}')" for g,n,e in GENES)+";\n")
    f.write("INSERT INTO DRUG_RESPONSE (SAMPLE_ID, RESPONSE) VALUES\n"+",\n".join(f"('{a}',{b})" for a,b in resp)+";\n")
    for i in range(0,len(rows),1000):
        f.write("INSERT INTO EXPRESSION (SAMPLE_ID, GENE, LEVEL) VALUES\n"+",\n".join(f"('{a}','{b}',{c})" for a,b,c in rows[i:i+1000])+";\n")
    f.write("INSERT INTO LENSES (LENS_ID, LENS) VALUES ('L1','drug uptake and transport'),('L2','cell metabolism and energy'),('L3','what the literature says matters most'),('L4','overlooked genes nobody has studied');\n")
