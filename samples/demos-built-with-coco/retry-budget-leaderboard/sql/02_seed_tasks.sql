-- 14 output-prediction tasks; EXPECTED_OUTPUT computed by running each snippet in Python (src/tasks.py)
INSERT INTO COCO_DEMOS.RETRY_BUDGET_LEADERBOARD.CODING_TASK (TASK_ID, SNIPPET, EXPECTED_OUTPUT)
SELECT * FROM VALUES
('T01','x=[3,1,2]
x.sort(reverse=True)
print(x[1]*10+x[0])','23'),
('T02','print(sum(i*i for i in range(1,8) if i%2))','84'),
('T03','s=''snowflake''
print(s[::-2])','eafos'),
('T04','d={}
for c in ''mississippi'': d[c]=d.get(c,0)+1
print(d[''s'']*d[''i'']-d[''p''])','14'),
('T05','a=[1,2,3]
b=a
b+= [4]
print(len(a)+sum(b))','14'),
('T06','print(len(set(''abracadabra''))*7%5)','0'),
('T07','def f(n): return 1 if n<2 else f(n-1)+f(n-2)
print(f(10))','89'),
('T08','print(int(''101'',2)+int(''17'',8)+int(''1f'',16))','51'),
('T09','x=0
for i in range(10):
    if i%3==0: continue
    x+=i
print(x)','27'),
('T10','print(sorted(''banana'', key=lambda c:(c!=''n'',c))[:3])','[''n'', ''n'', ''a'']'),
('T11','print(7//-2, -7%3)','-4 2'),
('T12','print(''''.join(str(i) for i in range(12))[8:13])','89101'),
('T13','import itertools
print(sum(1 for p in itertools.permutations(''abcd'') if p[0]<p[-1]))','12'),
('T14','print(round(2.675,2), round(0.5)+round(1.5))','2.67 2');
