#!/usr/bin/env python3
"""Independent SQLite Q4 oracle for generated .tbl files; no Flink code imported."""
import argparse
import csv
import datetime
import hashlib
import json
import pathlib
import sqlite3

QUERY = """
SELECT o_orderpriority, COUNT(*) AS order_count
FROM orders
WHERE o_orderdate >= '1993-07-01'
  AND o_orderdate < '1993-10-01'
  AND EXISTS (
    SELECT 1 FROM lineitem
    WHERE l_orderkey = o_orderkey
      AND l_commitdate < l_receiptdate
  )
GROUP BY o_orderpriority
ORDER BY o_orderpriority
"""
# SQLite uses ISO text dates here; validated ISO dates preserve the Q4 date ordering.

def dates(*values):
    for value in values:
        if datetime.date.fromisoformat(value).isoformat() != value:
            raise ValueError('Expected canonical ISO date: ' + value)

def digest(path):
    hasher = hashlib.sha256()
    with path.open('rb') as stream:
        for block in iter(lambda: stream.read(1024 * 1024), b''):
            hasher.update(block)
    return hasher.hexdigest()

def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('data_directory', type=pathlib.Path)
    args = parser.parse_args()
    directory = args.data_directory
    db = sqlite3.connect(':memory:')
    db.executescript('''
        PRAGMA foreign_keys=ON;
        CREATE TABLE orders (
          o_orderkey INTEGER PRIMARY KEY, o_orderpriority TEXT NOT NULL,
          o_orderdate TEXT NOT NULL);
        CREATE TABLE lineitem (
          l_orderkey INTEGER NOT NULL REFERENCES orders(o_orderkey),
          l_linenumber INTEGER NOT NULL, l_commitdate TEXT NOT NULL,
          l_receiptdate TEXT NOT NULL, PRIMARY KEY(l_orderkey,l_linenumber));
    ''')
    with (directory / 'orders.tbl').open(newline='') as source:
        for row in csv.reader(source, delimiter='|'):
            if len(row) != 10 or row[-1] != '':
                raise ValueError('Unexpected orders.tbl schema')
            dates(row[4])
            db.execute('INSERT INTO orders VALUES (?,?,?)', (int(row[0]), row[5], row[4]))
    with (directory / 'lineitem.tbl').open(newline='') as source:
        for row in csv.reader(source, delimiter='|'):
            if len(row) != 17 or row[-1] != '':
                raise ValueError('Unexpected lineitem.tbl schema')
            dates(row[11], row[12])
            db.execute('INSERT INTO lineitem VALUES (?,?,?,?)',
                       (int(row[0]), int(row[3]), row[11], row[12]))
    metadata = {
        'scale_factor': 0.01,
        'orders': db.execute('SELECT COUNT(*) FROM orders').fetchone()[0],
        'lineitems': db.execute('SELECT COUNT(*) FROM lineitem').fetchone()[0],
        'order_deletes': db.execute('SELECT COUNT(*) FROM orders WHERE o_orderkey % 17=0').fetchone()[0],
        'lineitem_deletes': db.execute('SELECT COUNT(*) FROM lineitem WHERE l_orderkey % 19=0').fetchone()[0],
        'files_sha256': {name: digest(directory / name) for name in ('orders.tbl', 'lineitem.tbl')},
        'sqlite_version': sqlite3.sqlite_version,
        'query': QUERY.strip(),
        'deletion_rule': 'DELETE orders where orderkey % 17=0; DELETE lineitem where orderkey % 19=0',
    }
    snapshots = {}
    for phase in ('insert', 'delete'):
        if phase == 'delete':
            # Order deletions intentionally leave lineitems. Remove FK enforcement after
            # validating the generated data, matching our streaming no-cascade contract.
            db.commit()
            db.execute('PRAGMA foreign_keys=OFF')
            db.execute('DELETE FROM orders WHERE o_orderkey % 17=0')
            db.execute('DELETE FROM lineitem WHERE l_orderkey % 19=0')
        result = db.execute(QUERY).fetchall()
        snapshots[phase] = dict(result)
        with (directory / ('expected-' + phase + '.tsv')).open('w') as target:
            for priority, count in result:
                target.write('%s\t%s\n' % (priority, count))
        print('SQL Q4 snapshot:', phase)
        for priority, count in result:
            print('  %s -> %s' % (priority, count))
    metadata['snapshots'] = snapshots
    (directory / 'baseline-metadata.json').write_text(json.dumps(metadata, indent=2) + '\n')
    with (directory / 'baseline-counts.properties').open('w') as target:
        for name in ('orders', 'lineitems', 'order_deletes', 'lineitem_deletes'):
            target.write('%s=%s\n' % (name, metadata[name]))
    print('BASELINE READY:', metadata['orders'], 'orders,', metadata['lineitems'], 'lineitems')

if __name__ == '__main__':
    main()
