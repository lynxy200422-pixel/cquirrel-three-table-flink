"""Prepare SF 0.1 initial streams, seeded updates, and independent SQLite snapshots."""
import json, random, sqlite3, sys
from collections import Counter
from pathlib import Path
tables, customer, out = map(Path, sys.argv[1:4])
perf = len(sys.argv) >= 6
warm, measured = map(int, sys.argv[4:6]) if perf else (0,600)
assert warm % 3 == measured % 3 == 0
out.mkdir()
db = sqlite3.connect(':memory:')
db.executescript("""
CREATE TABLE c(k INTEGER PRIMARY KEY, s TEXT);
CREATE TABLE o(k INTEGER PRIMARY KEY, c INTEGER, p TEXT, d TEXT);
CREATE TABLE l(o INTEGER, n INTEGER, d TEXT, r TEXT, PRIMARY KEY(o,n));
""")
def parse(path, cols):
    with path.open() as stream:
        for line in stream:
            fields=line.rstrip('\n').split('|')
            yield tuple(fields[i] for i in cols)
def write_row(f, row):
    f.write('\t'.join(map(str,row))+'\n')
sizes={}
for name,path,cols,file in [
    ('c',customer,(0,6),'customer.tsv'),
    ('o',tables/'orders.tbl',(0,1,5,4),'orders.tsv'),
    ('l',tables/'lineitem.tbl',(0,3,11,12),'lineitem.tsv')]:
    with (out/file).open('w') as f:
        def rows():
            for row in parse(path,cols):
                write_row(f,('INSERT',*row) if name=='c' else row)
                yield row
        db.executemany(f"INSERT INTO {name} VALUES ({','.join('?' for _ in cols)})",rows())
    sizes[name]=db.execute(f'SELECT count(*) FROM {name}').fetchone()[0]
scale = sys.argv[6] if len(sys.argv) == 7 else '0.1'
expected_sizes = {'0.1': {'c':15000,'o':150000,'l':600572},
                  '1': {'c':150000,'o':1500000,'l':6001215}}
assert sizes == expected_sizes[scale], sizes
assert db.execute('SELECT count(*) FROM o LEFT JOIN c ON c.k=o.c WHERE c.k IS NULL').fetchone()[0]==0
predicate="""o.d >= '1993-07-01' AND o.d < '1993-10-01'
 AND EXISTS (SELECT 1 FROM l WHERE l.o=o.k AND l.d<l.r)"""
join='FROM o JOIN c ON c.k=o.c'
segments=dict(db.execute(f'SELECT c.s,count(*) {join} WHERE {predicate} GROUP BY c.s'))
snapshot=f"SELECT o.p,count(*) {join} WHERE c.s='BUILDING' AND {predicate} GROUP BY o.p ORDER BY o.p"
# Bias toward potentially effective updates; this is a validation workload, not TPC-H refresh.
orders=list(db.execute(f"SELECT o.k,o.c,o.p,o.d {join} WHERE {predicate} AND c.s='BUILDING' ORDER BY o.k"))
customers=sorted({r[1] for r in orders})
lines=list(db.execute(f"SELECT l.* FROM l JOIN o ON o.k=l.o JOIN c ON c.k=o.c WHERE {predicate} AND c.s='BUILDING' AND l.d<l.r ORDER BY l.o,l.n"))
rng=random.Random(20261115)
points=[warm,warm+measured] if perf else sorted(rng.sample(range(1,601),10))
(out/'points.txt').write_text(''.join(f'{n}\n' for n in [0,*points]))
counts=Counter()
def save(n):
    with (out/f'expected-{n}.tsv').open('w') as f:
        for row in db.execute(snapshot):
            write_row(f,row)
save(0)
with (out/'updates.tsv').open('w') as f:
    kinds=[]
    for length in (warm, measured):
        batch=list('COL')*(length//3)
        rng.shuffle(batch)
        kinds.extend(batch)
    for n,kind in enumerate(kinds,1):
        if kind=='C':
            k=rng.choice(customers)
            row=(k,rng.choice(['BUILDING','AUTOMOBILE']))
            table='c'
        elif kind=='O':
            k,c,p,d=rng.choice(orders)
            row=(k,c,p,rng.choice([d,'1993-10-01']))
            table='o'
        else:
            k,i,d,r=rng.choice(lines)
            row=(k,i,d,rng.choice([r,d]))
            table='l'
        op=rng.choice(['INSERT','INSERT','DELETE'])
        write_row(f,(kind,op,*row))
        if op=='INSERT':
            db.execute(f"INSERT OR REPLACE INTO {table} VALUES ({','.join('?' for _ in row)})",row)
        else:
            db.execute({'c':'DELETE FROM c WHERE k=?','o':'DELETE FROM o WHERE k=?','l':'DELETE FROM l WHERE o=? AND n=?'}[table],
                       row[:2 if table=='l' else 1])
        counts[kind+'-'+op]+=1
        if n in points:
            save(n)
info=dict(scale=scale,rows=sizes,initial_qualified_by_segment=segments,seed=20261115,points=points,updates=dict(counts),warmup=warm,measured=measured)
(out/'metadata.json').write_text(json.dumps(info,indent=2)+'\n')
print(json.dumps(info))
