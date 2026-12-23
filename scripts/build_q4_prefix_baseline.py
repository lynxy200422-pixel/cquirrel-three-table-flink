#!/usr/bin/env python3
"""Independent SQL snapshots at fixed and reproducibly random update prefixes."""
import csv
import hashlib
import json
import pathlib
import random
import sqlite3
import sys
from tpch_q4_baseline import QUERY

data = pathlib.Path(sys.argv[1])
output = pathlib.Path(sys.argv[2])
output.mkdir()  # Preserve previous validation evidence; require a new directory.
seed = 20261008
points = {0, 1, 100, 600}
candidates = [n for n in range(2, 600) if n not in points]
points.update(random.Random(seed).sample(candidates, 6))
points = sorted(points)
db = sqlite3.connect(':memory:')
db.executescript('''
CREATE TABLE orders(o_orderkey INTEGER PRIMARY KEY,o_orderpriority TEXT,o_orderdate TEXT);
CREATE TABLE lineitem(l_orderkey INTEGER,l_linenumber INTEGER,l_commitdate TEXT,
                     l_receiptdate TEXT,PRIMARY KEY(l_orderkey,l_linenumber));
''')
with (data / 'orders.tbl').open() as source:
    db.executemany('INSERT INTO orders VALUES (?,?,?)',
                   ((int(r[0]), r[5], r[4]) for r in csv.reader(source, delimiter='|')))
with (data / 'lineitem.tbl').open() as source:
    db.executemany('INSERT INTO lineitem VALUES (?,?,?,?)',
                   ((int(r[0]), int(r[3]), r[11], r[12]) for r in csv.reader(source, delimiter='|')))
counts = {'order_upserts': 0, 'order_deletes': 0, 'line_upserts': 0, 'line_deletes': 0}
manifest = []

def snapshot(n):
    result = list(db.execute(QUERY))
    (output / ('expected-%s.tsv' % n)).write_text(''.join('%s\t%s\n' % r for r in result))
    entry = {'prefix': n, **counts, 'result': dict(result)}
    manifest.append(entry)
    print('SQL PREFIX %s: %s' % (n, dict(result)), flush=True)

snapshot(0)
with (data / 'performance-workload.tsv').open() as source:
    events = list(csv.DictReader(source, delimiter='\t'))
assert len(events) == 600
for n, event in enumerate(events, 1):
    key = int(event['orderKey'])
    insert = event['operation'] == 'INSERT'
    assert event['operation'] in ('INSERT', 'DELETE')
    if event['relation'] == 'orders':
        if insert:
            db.execute('INSERT OR REPLACE INTO orders VALUES (?,?,?)',
                       (key, event['priority'], event['orderDate']))
            counts['order_upserts'] += 1
        else:
            db.execute('DELETE FROM orders WHERE o_orderkey=?', (key,))
            counts['order_deletes'] += 1
    else:
        assert event['relation'] == 'lineitem'
        number = int(event['lineNumber'])
        if insert:
            db.execute('INSERT OR REPLACE INTO lineitem VALUES (?,?,?,?)',
                       (key, number, event['commitDate'], event['receiptDate']))
            counts['line_upserts'] += 1
        else:
            db.execute('DELETE FROM lineitem WHERE l_orderkey=? AND l_linenumber=?', (key, number))
            counts['line_deletes'] += 1
    if n in points:
        snapshot(n)
with (output / 'checkpoints.tsv').open('w') as target:
    writer = csv.writer(target, delimiter='\t', lineterminator='\n')
    writer.writerow(['prefix', *counts.keys()])
    for row in manifest:
        writer.writerow([row['prefix'], *(row[key] for key in counts)])
metadata = {
    'checkpoint_seed': seed, 'checkpoints': points, 'fixed_checkpoints': [0, 1, 100, 600],
    'random_checkpoints': sorted(set(points) - {0, 1, 100, 600}),
    'update_sequence_rows': len(events), 'sqlite_version': sqlite3.sqlite_version,
    'workload_sha256': hashlib.sha256((data / 'performance-workload.tsv').read_bytes()).hexdigest(),
    'query': QUERY.strip(), 'snapshots': manifest,
}
(output / 'metadata.json').write_text(json.dumps(metadata, indent=2) + '\n')
print('SQL PREFIX BASELINE READY: %s checkpoints' % len(points), flush=True)
