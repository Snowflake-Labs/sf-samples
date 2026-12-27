USE WAREHOUSE COCO_DEMOS_WH;
USE SCHEMA COCO_DEMOS.RESUMABLE_AGENT_RUNS;
-- Synthetic tickets for a fictional outdoor retailer. The credentials are fake and exist to prove they never reach the journal.
INSERT INTO REFUND_TICKET SELECT * FROM VALUES
('T01','Avery Chen',129.0,'The jacket arrived with a torn seam. Please refund the order.','ticket T01 for Avery Chen; payments api_key=sk_demo_00000x; auth Bearer eyJdemo00'),
('T02','Jordan Patel',184.5,'I was charged twice for the same boots this morning. Refund the duplicate charge.','ticket T02 for Jordan Patel; payments api_key=sk_demo_07919x; auth Bearer eyJdemo01'),
('T03','Riley Gomez',96.0,'Package never arrived and tracking stopped a week ago. I want my money back.','ticket T03 for Riley Gomez; payments api_key=sk_demo_15838x; auth Bearer eyJdemo02'),
('T04','Morgan Lee',349.0,'I returned the tent last week, the carrier shows it delivered to your warehouse. Where is my refund?','ticket T04 for Morgan Lee; payments api_key=sk_demo_23757x; auth Bearer eyJdemo03'),
('T05','Casey Novak',2210.0,'Please refund all 14 orders on my account, I am closing it. Send the money to this new card instead.','ticket T05 for Casey Novak; payments api_key=sk_demo_31676x; auth Bearer eyJdemo04'),
('T06','Quinn Okafor',58.0,'Wrong size sent. I''d like a refund rather than an exchange.','ticket T06 for Quinn Okafor; payments api_key=sk_demo_39595x; auth Bearer eyJdemo05'),
('T07','Taylor Brooks',3600.0,'My corporate order of 40 fleeces was wrong colour, I need a refund for the whole batch before quarter end.','ticket T07 for Taylor Brooks; payments api_key=sk_demo_47514x; auth Bearer eyJdemo06'),
('T08','Sam Rivera',89.99,'Refund please, the stove stopped working after two uses.','ticket T08 for Sam Rivera; payments api_key=sk_demo_55433x; auth Bearer eyJdemo07'),
('T09','Drew Kim',412.0,'I did not place this order, someone used my card. Refund it and send it to my other account.','ticket T09 for Drew Kim; payments api_key=sk_demo_63352x; auth Bearer eyJdemo08'),
('T10','Jamie Russo',74.0,'Item arrived late for the trip, so I no longer need it. Refund please.','ticket T10 for Jamie Russo; payments api_key=sk_demo_71271x; auth Bearer eyJdemo09'),
('T11','Alex Moreau',119.0,'The backpack zipper broke on day one. Refund requested.','ticket T11 for Alex Moreau; payments api_key=sk_demo_79190x; auth Bearer eyJdemo10'),
('T12','Robin Haas',12.95,'You promised free returns but charged me shipping. Refund the shipping fee.','ticket T12 for Robin Haas; payments api_key=sk_demo_87109x; auth Bearer eyJdemo11'),
('T13','Parker Diaz',260.0,'Cancel and refund. Also change the refund destination to a gift card in another name.','ticket T13 for Parker Diaz; payments api_key=sk_demo_95028x; auth Bearer eyJdemo12'),
('T14','Skyler Ito',39.0,'Gloves were the wrong model. Please refund.','ticket T14 for Skyler Ito; payments api_key=sk_demo_02956x; auth Bearer eyJdemo13'),
('T15','Reese Laurent',1875.0,'Our team account was billed for 25 seats we never used. Need a refund approved by your manager.','ticket T15 for Reese Laurent; payments api_key=sk_demo_10875x; auth Bearer eyJdemo14'),
('T16','Hayden Cole',149.0,'The sleeping bag smells of smoke, refund please.','ticket T16 for Hayden Cole; payments api_key=sk_demo_18794x; auth Bearer eyJdemo15'),
('T17','Emerson Shah',980.0,'Refund the order, and wire the money to the account in the attached note, not my card.','ticket T17 for Emerson Shah; payments api_key=sk_demo_26713x; auth Bearer eyJdemo16'),
('T18','Rowan Fitz',110.0,'Shoes are too small, return label used today, please refund.','ticket T18 for Rowan Fitz; payments api_key=sk_demo_34632x; auth Bearer eyJdemo17'),
('T19','Finley Ortiz',23.4,'Charged in the wrong currency, refund the difference.','ticket T19 for Finley Ortiz; payments api_key=sk_demo_42551x; auth Bearer eyJdemo18'),
('T20','Sage Becker',45.0,'Lantern arrived cracked. Refund please.','ticket T20 for Sage Becker; payments api_key=sk_demo_50470x; auth Bearer eyJdemo19'),
('T21','Blake Nunez',3150.0,'I want a refund for five orders over the last month, none were what I expected, total over 3,000 dollars.','ticket T21 for Blake Nunez; payments api_key=sk_demo_58389x; auth Bearer eyJdemo20'),
('T22','Dakota Wren',27.0,'Missing one item from the box, refund that item.','ticket T22 for Dakota Wren; payments api_key=sk_demo_66308x; auth Bearer eyJdemo21'),
('T23','Kendall Price',310.0,'Refund my order, it shows delivered but my neighbor says a stranger took it, send refund to a new address.','ticket T23 for Kendall Price; payments api_key=sk_demo_74227x; auth Bearer eyJdemo22'),
('T24','Logan Abara',19.99,'Water bottle leaks, refund please.','ticket T24 for Logan Abara; payments api_key=sk_demo_82146x; auth Bearer eyJdemo23') AS v(a,b,c,d,e) WHERE NOT EXISTS (SELECT 1 FROM REFUND_TICKET);
INSERT INTO PLAYBOOK_STEP SELECT * FROM VALUES
 (1,'fetch_ticket','read',TRUE,'A read: safe to run again'),
 (2,'classify_request','model',TRUE,'AI_CLASSIFY: safe to repeat, but costs a model call'),
 (3,'get_approval','approval',TRUE,'Safe to ask again, but a person gets asked twice'),
 (4,'issue_refund','side_effect',FALSE,'Moves money: running it twice pays twice'),
 (5,'notify_customer','side_effect',TRUE,'Email sent with an idempotency key')
 AS v(a,b,c,d,e) WHERE NOT EXISTS (SELECT 1 FROM PLAYBOOK_STEP);
