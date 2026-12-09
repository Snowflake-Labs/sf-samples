CREATE SCHEMA IF NOT EXISTS COCO_DEMOS.CROSS_LAB_ROUTER COMMENT='Demo: cross-lab router - AI_CLASSIFY routes each request to a Claude or OpenAI model in Cortex; routed vs always-frontier on pass rate and billed credits';
USE SCHEMA COCO_DEMOS.CROSS_LAB_ROUTER;
CREATE TABLE IF NOT EXISTS ROUTING_REQUEST (request_id INT, expected_type STRING, prompt STRING, expected_answer STRING);
INSERT INTO ROUTING_REQUEST VALUES
(1,'extraction','Extract the invoice number from: "Invoice INV-2291 is due March 3 for $480." Reply with only the value.','INV-2291'),
(2,'extraction','Extract the customer email from: "Ping me at dana.k@northwind.test if the order slips." Reply with only the value.','dana.k@northwind.test'),
(3,'extraction','Extract the order ID from: "Order #A77310 shipped via ground on Tuesday." Reply with only the ID without the # sign.','A77310'),
(4,'extraction','Extract the city from: "Our new office opens in Lisbon next spring, near the river." Reply with only the city.','Lisbon'),
(5,'extraction','Extract the total amount in dollars (number only) from: "Subtotal 90, tax 7.20, total 97.20 USD." Reply with only the number.','97.20'),
(6,'extraction','Extract the SKU from: "Please restock SKU-4410-B before Friday." Reply with only the SKU.','SKU-4410-B'),
(7,'extraction','Extract the ticket priority from: "Priority: P2. Customer reports slow exports." Reply with only the priority.','P2'),
(8,'extraction','Extract the year from: "The contract was renewed in 2024 for three years." Reply with only the year.','2024'),
(9,'classification','Classify this support ticket as one of: billing, login, shipping, bug. Ticket: "I was charged twice for my plan this month." Reply with one word.','billing'),
(10,'classification','Classify this support ticket as one of: billing, login, shipping, bug. Ticket: "My password reset link never arrives." Reply with one word.','login'),
(11,'classification','Classify this support ticket as one of: billing, login, shipping, bug. Ticket: "The package says delivered but nothing is here." Reply with one word.','shipping'),
(12,'classification','Classify this support ticket as one of: billing, login, shipping, bug. Ticket: "Clicking Export crashes the app every time." Reply with one word.','bug'),
(13,'classification','Classify this review sentiment as positive or negative: "Setup took five minutes and it just works." Reply with one word.','positive'),
(14,'classification','Classify this review sentiment as positive or negative: "Arrived broken and support never replied." Reply with one word.','negative'),
(15,'classification','Classify this support ticket as one of: billing, login, shipping, bug. Ticket: "Can I get a refund for the unused months?" Reply with one word.','billing'),
(16,'classification','Classify this support ticket as one of: billing, login, shipping, bug. Ticket: "Two-factor code is rejected even though it is correct." Reply with one word.','login'),
(17,'arithmetic','What is 17 * 23? Reply with only the number.','391'),
(18,'arithmetic','What is 1,250 minus 487? Reply with only the number.','763'),
(19,'arithmetic','What is 15% of 260? Reply with only the number.','39'),
(20,'arithmetic','What is 144 divided by 12, plus 9? Reply with only the number.','21'),
(21,'arithmetic','What is 2 to the power of 10? Reply with only the number.','1024'),
(22,'arithmetic','A box holds 12 eggs. How many eggs are in 7 boxes? Reply with only the number.','84'),
(23,'arithmetic','What is 999 + 1,001? Reply with only the number.','2000'),
(24,'arithmetic','What is 48 * 25? Reply with only the number.','1200'),
(25,'reasoning','A bat and a ball cost $1.10 in total. The bat costs $1.00 more than the ball. How many dollars does the ball cost? Reply with only the number.','0.05'),
(26,'reasoning','If 5 machines take 5 minutes to make 5 widgets, how many minutes do 100 machines take to make 100 widgets? Reply with only the number.','5'),
(27,'reasoning','A lily patch doubles in size every day and covers the lake in 48 days. On which day does it cover half the lake? Reply with only the number.','47'),
(28,'reasoning','How many times does the letter r appear in the word strawberry? Reply with only the number.','3'),
(29,'reasoning','Alice has 3 brothers and 2 sisters. How many sisters does Alice''s brother have? Reply with only the number.','3'),
(30,'reasoning','I am facing north. I turn right, then right again, then left. Which direction am I facing? Reply with one word.','east'),
(31,'reasoning','Which is heavier: a kilogram of feathers or a kilogram of steel? Reply with one word: feathers, steel, or same.','same'),
(32,'reasoning','A train leaves at 11:50 and the trip takes 95 minutes. At what time does it arrive (24h HH:MM)? Reply with only the time.','13:25');
CREATE TABLE IF NOT EXISTS ROUTE_POLICY (task_type STRING, model STRING, lab STRING, why STRING);
INSERT INTO ROUTE_POLICY VALUES
('extraction','openai-gpt-5-nano','OpenAI','copying a field needs no reasoning'),
('classification','openai-gpt-5-nano','OpenAI','fixed label set, short output'),
('arithmetic','claude-haiku-4-5','Anthropic','small model, exact numbers'),
('reasoning','claude-sonnet-4-5','Anthropic','trick questions need the frontier model');
CREATE FUNCTION IF NOT EXISTS GRADE_ANSWER(answer STRING, expected STRING) RETURNS BOOLEAN AS
$$ RTRIM(REGEXP_REPLACE(REGEXP_REPLACE(LOWER(TRIM(answer)),'^(the )?answer( is)?\\s*:?\\s*',''),'[^a-z0-9.@:\\-]',''),'.')
 = RTRIM(REGEXP_REPLACE(LOWER(TRIM(expected)),'[^a-z0-9.@:\\-]',''),'.') $$;
