#!/usr/bin/env python3
"""Prepare fixed warmup/measured workloads and three independent SQL snapshots."""
import argparse
import csv
import hashlib
import json
import pathlib
import random
import sqlite3
from tpch_q4_baseline import QUERY

parser = argparse.ArgumentParser()
parser.add_argument('data', type=pathlib.Path)
parser.add_argument('output', type=pathlib.Path)
parser.add_argument('--scale', type=float, required=True)
parser.add_argument('--warmup', type=int, default=10000)
parser.add_argument('--measured', type=int, default=50000)
args = parser.parse_args()
args.output.mkdir()
db = sqlite3.connect(':memory:')
db.executescript('''
CREATE TABLE orders(o_orderkey INTEGER PRIMARY KEY,o_orderpriority TEXT,o_orderdate TEXT);
CREATE TABLE lineitem(l_orderkey INTEGER,l_linenumber INTEGER,l_commitdate TEXT,l_receiptdate TEXT,
                     PRIMARY KEY(l_orderkey,l_linenumber));
''')
with (args.data/'orders.tbl').open() as source:
    db.executemany('INSERT INTO orders VALUES (?,?,?)',
                   ((int(r[0]),r[5],r[4]) for r in csv.reader(source,delimiter='|')))
with (args.data/'lineitem.tbl').open() as source:
    db.executemany('INSERT INTO lineitem VALUES (?,?,?,?)',
                   ((int(r[0]),int(r[3]),r[11],r[12]) for r in csv.reader(source,delimiter='|')))
order_count=db.execute('SELECT COUNT(*) FROM orders').fetchone()[0]
line_count=db.execute('SELECT COUNT(*) FROM lineitem').fetchone()[0]
candidates=db.execute("SELECT o_orderkey,o_orderpriority,o_orderdate FROM orders WHERE o_orderdate>='1993-07-01' AND o_orderdate<'1993-10-01' ORDER BY o_orderkey").fetchall()
line_candidates=db.execute("SELECT l_orderkey,l_linenumber FROM lineitem JOIN orders ON l_orderkey=o_orderkey WHERE o_orderdate>='1993-07-01' AND o_orderdate<'1993-10-01' ORDER BY l_orderkey,l_linenumber").fetchall()
seed=20261009
rng=random.Random(seed)
priorities=['1-URGENT','2-HIGH','3-MEDIUM','4-NOT SPECIFIED','5-LOW']
metadata={'scale_factor':args.scale,'seed':seed,'orders':order_count,'lineitems':line_count,
          'warmup_updates':args.warmup,'measured_updates':args.measured,'query':QUERY.strip(),
          'sqlite_version':sqlite3.sqlite_version,'candidate_orders':len(candidates),
          'candidate_lineitems':len(line_candidates),'snapshots':{},'operation_counts':{}}

def snapshot(phase):
    result=db.execute(QUERY).fetchall()
    (args.output/('expected-phase-%s.tsv'%phase)).write_text(''.join('%s\t%s\n'%r for r in result))
    metadata['snapshots'][str(phase)]=dict(result)
    print('SQL PHASE',phase,dict(result),flush=True)

snapshot(0)
with (args.output/'workload.tsv').open('w') as target:
    writer=csv.writer(target,delimiter='\t',lineterminator='\n')
    writer.writerow(['phase','relation','operation','orderKey','lineNumber','priority','orderDate','commitDate','receiptDate'])
    for phase,length in [(1,args.warmup),(2,args.measured)]:
        counts={'order_upserts':0,'order_deletes':0,'line_upserts':0,'line_deletes':0}
        for _ in range(length):
            insert=rng.random()<0.5
            operation='INSERT' if insert else 'DELETE'
            if rng.random()<0.4:
                key,_,date=rng.choice(candidates)
                priority=rng.choice(priorities)
                writer.writerow([phase,'orders',operation,key,'',priority,date,'',''])
                if insert:
                    db.execute('INSERT OR REPLACE INTO orders VALUES (?,?,?)',(key,priority,date))
                    counts['order_upserts']+=1
                else:
                    db.execute('DELETE FROM orders WHERE o_orderkey=?',(key,))
                    counts['order_deletes']+=1
            else:
                key,number=rng.choice(line_candidates)
                commit='1993-08-01'; receipt='1993-08-05' if rng.random()<0.5 else commit
                writer.writerow([phase,'lineitem',operation,key,number,'','',commit,receipt])
                if insert:
                    db.execute('INSERT OR REPLACE INTO lineitem VALUES (?,?,?,?)',(key,number,commit,receipt))
                    counts['line_upserts']+=1
                else:
                    db.execute('DELETE FROM lineitem WHERE l_orderkey=? AND l_linenumber=?',(key,number))
                    counts['line_deletes']+=1
        snapshot(phase)
        metadata['operation_counts'][str(phase)]=counts
metadata['workload_sha256']=hashlib.sha256((args.output/'workload.tsv').read_bytes()).hexdigest()
for name in ['orders.tbl','lineitem.tbl']:
    h=hashlib.sha256()
    with (args.data/name).open('rb') as source:
        for b in iter(lambda:source.read(1024*1024),b''): h.update(b)
    metadata[name+'_sha256']=h.hexdigest()
(args.output/'metadata.json').write_text(json.dumps(metadata,indent=2)+'\n')
print('PARALLEL WORKLOAD READY:',order_count,line_count,args.warmup,args.measured,flush=True)
