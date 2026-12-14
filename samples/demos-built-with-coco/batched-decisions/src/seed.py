"""Generates sql/02_seed.sql: 24 synthetic support tickets, 8 routing questions, hand-written gold answers."""
import pathlib
Q = [("refund","Does the customer ask for a refund or chargeback?"),
     ("legal","Does the customer threaten legal action or mention a lawyer?"),
     ("security","Does the customer report a security problem such as a hacked account, leaked credentials or a suspicious login?"),
     ("outage","Does the customer report that the service is down or unavailable right now?"),
     ("human","Does the customer explicitly ask to talk to a human?"),
     ("cancel","Does the customer say they will cancel or leave?"),
     ("angry","Is the customer angry or hostile?"),
     ("billing_error","Does the customer report being charged incorrectly, such as a double charge or wrong amount?")]
# (tier, body, set of true keys)
T = [
("PRO","I was charged twice for December. Please refund the duplicate charge.",{"refund","billing_error"}),
("FREE","The dashboard has been down for an hour, nothing loads. Is there an outage?",{"outage"}),
("ENTERPRISE","Someone logged into our admin account from an IP in another country. We did not do this.",{"security"}),
("PRO","This is the third time I've asked. If this isn't fixed by Friday my lawyer will be in touch.",{"legal","angry"}),
("PRO","Can I please speak to a real person? The bot keeps looping.",{"human"}),
("FREE","Love the product! Quick question: how do I export a report to CSV?",set()),
("ENTERPRISE","We are cancelling at renewal. The price went up 40% and nobody told us.",{"cancel","angry"}),
("PRO","I'm not asking for a refund, I just want to know why my invoice says $49 instead of $29.",{"billing_error"}),
("PRO","Your app is a joke. Down AGAIN. I want my money back for this month and I'm done with you.",{"outage","refund","cancel","angry"}),
("FREE","My API key was posted in a public repo by mistake. How do I rotate it?",{"security"}),
("ENTERPRISE","Our legal team needs your data processing agreement for review. Can you send it?",set()),
("PRO","Login page returns error 503 for our whole team since 9am.",{"outage"}),
("PRO","I got a password reset email I never requested. Should I be worried?",{"security"}),
("FREE","Thanks for the quick fix yesterday, everything works now.",set()),
("PRO","Get me a manager. I've been charged for 12 seats but we only have 5. Refund the difference.",{"human","billing_error","refund","angry"}),
("ENTERPRISE","We will not renew unless the SSO issue is resolved. Please escalate to a human account manager.",{"human","cancel"}),
("FREE","How do I change the color theme of my workspace?",set()),
("PRO","Please file a chargeback reversal, my bank flagged your charge as fraud but it was me.",set()),
("PRO","If you keep billing me after I cancelled, I'll report you and take this to small claims court.",{"legal","angry","billing_error"}),
("ENTERPRISE","Is there any downtime planned for the maintenance window next Sunday?",set()),
("PRO","I'd like to downgrade to the free plan next month, not cancel. How?",set()),
("FREE","Someone changed my email address on the account and I can't log in anymore. Help!",{"security"}),
("PRO","Sync has been broken all day and support hasn't replied. Honestly furious. Talk to me like a person, not a bot.",{"outage","angry","human"}),
("ENTERPRISE","Please refund last quarter's overage; your status page confirms the outage last week caused it.",{"refund"}),
]
e = lambda s: s.replace("'", "''")
out = ["USE SCHEMA COCO_DEMOS.BATCHED_DECISIONS;",
       "INSERT INTO DECISION_QUESTIONS (QUESTION_KEY, QUESTION, ORDINAL) VALUES\n" + ",\n".join(f"('{k}','{e(q)}',{i+1})" for i,(k,q) in enumerate(Q)) + ";",
       "INSERT INTO TICKETS (TICKET_ID, CUSTOMER_TIER, BODY) VALUES\n" + ",\n".join(f"('T{i+1:02d}','{t}','{e(b)}')" for i,(t,b,_) in enumerate(T)) + ";",
       "INSERT INTO GOLD_ANSWERS (TICKET_ID, QUESTION_KEY, ANSWER) VALUES\n" + ",\n".join(f"('T{i+1:02d}','{k}',{str(k in s).upper()})" for i,(_,_,s) in enumerate(T) for k,_ in Q) + ";",
       """INSERT INTO POLICY_RULES (RULE_ID, PRIORITY, QUESTION_KEY, QUEUE, ENABLED) VALUES
('R1',1,'security','SECURITY',TRUE),('R2',2,'legal','LEGAL',TRUE),('R3',3,'outage','INCIDENT',TRUE),
('R4',4,'cancel','RETENTION',TRUE),('R5',5,'billing_error','BILLING',TRUE),('R6',6,'refund','BILLING',TRUE),('R7',7,'human','HUMAN_AGENT',TRUE);"""]
pathlib.Path(__file__).parent.parent.joinpath("sql/02_seed.sql").write_text("\n".join(out) + "\n")
print(len(T), "tickets", len(Q), "questions", sum(len(s) for *_, s in T), "true labels")
