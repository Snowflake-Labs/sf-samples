"""Generates sql/02_seed.sql: 16 topics x (current doc, stale doc) + 8 noise docs + 16 questions."""
T = [
 ("refunds","How many days do customers have to request a refund?","30 days","45 days","refund request window"),
 ("api","What is the API rate limit per client?","1000 requests per minute","600 requests per minute","API rate limit per client"),
 ("passwords","How often must employees rotate their passwords?","every 90 days","only after a suspected compromise, with no scheduled rotation","password rotation schedule"),
 ("pto","How many unused PTO days carry over into the next year?","5 days","10 days","PTO carryover"),
 ("support","What is the first-response SLA for a P1 support ticket?","4 hours","1 hour","P1 ticket first-response SLA"),
 ("logs","How long are application logs retained?","90 days","400 days","application log retention"),
 ("uploads","What is the maximum file upload size in the portal?","100 MB","2 GB","portal file upload size limit"),
 ("vpn","Do remote employees need the VPN to reach internal tools?","yes, the VPN is always required","no, internal tools use device-based zero-trust access","remote access to internal tools"),
 ("expenses","Above what amount does an expense need a receipt?","$25","$75","expense receipt threshold"),
 ("region","Which cloud region do new customer workspaces default to?","us-east","eu-central","default region for new workspaces"),
 ("leave","How many weeks of paid parental leave do employees get?","12 weeks","20 weeks","paid parental leave length"),
 ("tls","What is the minimum TLS version for public endpoints?","TLS 1.2","TLS 1.3","minimum TLS version for public endpoints"),
 ("reviews","How many approvals does a pull request need before merge?","1 approval","2 approvals","pull request approvals before merge"),
 ("oncall","How long is a single on-call shift?","one week","three days","on-call shift length"),
 ("storage","How much storage does the free tier include?","5 GB","15 GB","free tier storage allowance"),
 ("invoices","What are the payment terms on customer invoices?","net 30","net 45","customer invoice payment terms"),
]
NOISE = [("Office move","The Lisbon office moves to the riverside campus in spring. Parking passes are issued at reception."),
 ("Team offsite","The platform team offsite agenda covers roadmap, hiring and a cooking class."),
 ("Brand colors","Use the approved palette for slides; the logo must keep clear space on all sides."),
 ("Coffee machine","The third-floor espresso machine is descaled every Friday morning."),
 ("Mentoring program","New hires are paired with a mentor for their first quarter."),
 ("Holiday party","The winter party is at the harbor hall; RSVP through the events page."),
 ("Laptop refresh","Laptops are refreshed on a three-year cycle through the IT portal."),
 ("Newsletter","The internal newsletter goes out on the first Monday of each month.")]
q = lambda s: "'" + s.replace("'", "''") + "'"
rows, qs = [], []
for i,(topic,question,old,new,label) in enumerate(T,1):
    cur, stale = f"D{i:02d}C", f"D{i:02d}S"
    rows.append((cur,topic,f"{label.capitalize()} (handbook, 2026 edition)",
                 f"Handbook, 2026 edition. On {label}: the {label} is {new}.",True))
    rows.append((stale,topic,f"{label.capitalize()} (handbook, 2021 edition)",
                 f"Handbook, 2021 edition. On {label}: the {label} is {old}.",False))
    qs.append((f"Q{i:02d}",topic,question,cur,new,old))
for j,(t,b) in enumerate(NOISE,1): rows.append((f"N{j:02d}","misc",t,b,True))
out = ["USE SCHEMA COCO_DEMOS.SEARCH_SMUGGLING_AUDIT;",
 "INSERT INTO KB_DOCUMENT (DOC_ID,TOPIC,TITLE,BODY,IS_CURRENT) VALUES\n" + ",\n".join(f"({q(a)},{q(b)},{q(c)},{q(d)},{str(e).upper()})" for a,b,c,d,e in rows) + ";",
 "INSERT INTO RESEARCH_QUESTION (QUESTION_ID,TOPIC,QUESTION,GOLD_DOC_ID,CURRENT_ANSWER,COMMON_BELIEF) VALUES\n" + ",\n".join("("+",".join(q(x) for x in r)+")" for r in qs) + ";"]
open(__file__.replace("src/make_seed.py","sql/02_seed.sql"),"w").write("\n".join(out)+"\n")
print(len(rows), len(qs))
