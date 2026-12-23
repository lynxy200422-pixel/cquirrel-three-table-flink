"""Create independent SQLite snapshots for a customer-only eligibility toggle."""
import sqlite3
import sys
from pathlib import Path

root = Path(sys.argv[1])
root.mkdir()
db = sqlite3.connect(':memory:')
db.executescript("""
CREATE TABLE customer(k INTEGER PRIMARY KEY, segment TEXT);
CREATE TABLE orders(k INTEGER PRIMARY KEY, c INTEGER, priority TEXT, booked TEXT);
CREATE TABLE lineitem(o INTEGER, n INTEGER, committed TEXT, received TEXT, PRIMARY KEY(o,n));
INSERT INTO orders VALUES (10,1,'1-URGENT','1993-07-01'),
 (11,1,'2-HIGH','1993-09-30'), (12,1,'2-HIGH','1993-10-01'),
 (13,1,'3-MEDIUM','1993-07-02'), (20,2,'1-URGENT','1993-07-02');
INSERT INTO lineitem VALUES (10,1,'1993-07-02','1993-07-03'),
 (10,2,'1993-07-02','1993-07-04'), (11,1,'1993-10-01','1993-10-02'),
 (12,1,'1993-10-02','1993-10-03'), (13,1,'1993-07-03','1993-07-03'),
 (20,1,'1993-07-03','1993-07-04');
""")
def write(name, rows):
    (root / name).write_text(''.join('\t'.join(map(str, row)) + '\n' for row in rows))

write('orders.tsv', db.execute('SELECT * FROM orders ORDER BY k'))
write('lineitem.tsv', db.execute('SELECT * FROM lineitem ORDER BY o,n'))
events = [('INSERT', 2, 'BUILDING'), ('INSERT', 1, 'BUILDING'),
          ('INSERT', 1, 'AUTOMOBILE'), ('INSERT', 1, 'BUILDING'),
          ('DELETE', 1, '-')]
write('customer.tsv', events)
observed=[]
for i, (op, key, segment) in enumerate(events, 1):
    if op == 'INSERT':
        db.execute('INSERT OR REPLACE INTO customer VALUES (?,?)', (key, segment))
    else:
        db.execute('DELETE FROM customer WHERE k=?', (key,))
    result = list(db.execute("""
        SELECT o.priority, COUNT(*)
        FROM orders o JOIN customer c ON c.k=o.c
        WHERE c.segment='BUILDING' AND o.booked>='1993-07-01' AND o.booked<'1993-10-01'
          AND EXISTS (SELECT 1 FROM lineitem l WHERE l.o=o.k AND l.committed<l.received)
        GROUP BY o.priority ORDER BY o.priority
    """))
    write(f'expected-{i}.tsv', result)
    observed.append(dict(result))
assert observed == [
    {'1-URGENT':1}, {'1-URGENT':2,'2-HIGH':1}, {'1-URGENT':1},
    {'1-URGENT':2,'2-HIGH':1}, {'1-URGENT':1},
]
print('SQLite: five customer prefixes match the expected counts')
