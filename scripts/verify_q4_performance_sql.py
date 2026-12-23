#!/usr/bin/env python3
"""Validate all exported performance-workload prefixes with independent SQLite SQL."""
import collections
import csv
import json
import pathlib
import sqlite3
import sys
from tpch_q4_baseline import QUERY

directory = pathlib.Path(sys.argv[1])
db = sqlite3.connect(':memory:')
db.executescript('''
CREATE TABLE orders (o_orderkey INTEGER PRIMARY KEY,o_orderpriority TEXT,o_orderdate TEXT);
CREATE TABLE lineitem (l_orderkey INTEGER,l_linenumber INTEGER,l_commitdate TEXT,
                      l_receiptdate TEXT,PRIMARY KEY(l_orderkey,l_linenumber));
''')
with (directory / 'orders.tbl').open() as source:
    db.executemany('INSERT INTO orders VALUES (?,?,?)',
                   ((int(r[0]), r[5], r[4]) for r in csv.reader(source, delimiter='|')))
with (directory / 'lineitem.tbl').open() as source:
    db.executemany('INSERT INTO lineitem VALUES (?,?,?,?)',
                   ((int(r[0]), int(r[3]), r[11], r[12]) for r in csv.reader(source, delimiter='|')))
before = dict(db.execute(QUERY))
with (directory / 'expected-insert.tsv').open() as source:
    assert before == {r[0]: int(r[1]) for r in csv.reader(source, delimiter='\t')}
changes = {'warmup': collections.defaultdict(list), 'measured': collections.defaultdict(list)}
inputs = collections.Counter()
with (directory / 'performance-workload.tsv').open() as source:
    for event in csv.DictReader(source, delimiter='\t'):
        phase = event['phase']
        inputs[phase] += 1
        key = int(event['orderKey'])
        if event['relation'] == 'orders':
            if event['operation'] == 'INSERT':
                db.execute('INSERT OR REPLACE INTO orders VALUES (?,?,?)',
                           (key, event['priority'], event['orderDate']))
            else:
                db.execute('DELETE FROM orders WHERE o_orderkey=?', (key,))
        else:
            number = int(event['lineNumber'])
            if event['operation'] == 'INSERT':
                db.execute('INSERT OR REPLACE INTO lineitem VALUES (?,?,?,?)',
                           (key, number, event['commitDate'], event['receiptDate']))
            else:
                db.execute('DELETE FROM lineitem WHERE l_orderkey=? AND l_linenumber=?', (key, number))
        after = dict(db.execute(QUERY))
        for group in sorted(before.keys() | after.keys()):
            if before.get(group, 0) != after.get(group, 0):
                changes[phase][group].append('%s -> %s' % (group, after.get(group, 0)))
        before = after
assert inputs == {'warmup': 100, 'measured': 500}, inputs
for phase in changes:
    expected = collections.defaultdict(list)
    for row in (directory / ('performance-oracle-' + phase + '-changes.txt')).read_text().splitlines():
        group = row.split(' -> ')[0]
        expected[group].append(row)
    assert changes[phase] == expected, phase + ' SQL/Java oracle changelog mismatch'
with (directory / 'performance-oracle-final.tsv').open() as source:
    assert before == {r[0]: int(r[1]) for r in csv.reader(source, delimiter='\t')}
summary = {
    'status': 'PASS', 'sql_update_prefixes_checked': 600,
    'warmup_updates': inputs['warmup'], 'measured_updates': inputs['measured'],
    'warmup_changes': sum(map(len, changes['warmup'].values())),
    'measured_changes': sum(map(len, changes['measured'].values())),
    'final_snapshot': before, 'sqlite_version': sqlite3.sqlite_version,
    'remaining_orders': db.execute('SELECT COUNT(*) FROM orders').fetchone()[0],
    'remaining_lineitems': db.execute('SELECT COUNT(*) FROM lineitem').fetchone()[0],
}
(directory / 'performance-sql-verification.json').write_text(json.dumps(summary, indent=2) + '\n')
print('PERFORMANCE SQL VERIFICATION PASS: all 600 update prefixes match Java oracle')
print(json.dumps(summary, indent=2))
