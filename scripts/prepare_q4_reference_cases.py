"""Independent SQLite expectations for identity/upsert and FK-state edge cases."""
import csv,hashlib,json,pathlib,sqlite3,sys
from tpch_q4_baseline import QUERY
root=pathlib.Path(sys.argv[1]);root.mkdir()
data=root/'data';sql=root/'sql';phased=root/'phased';data.mkdir();sql.mkdir();phased.mkdir()
# One unrelated rejected tuple in each initial relation. Sources are deliberately nonempty.
(data/'orders.tbl').write_text('501|1|O|0|1993-06-30|3-MEDIUM|C|0|initial|\n')
(data/'lineitem.tbl').write_text('501|1|1|1|1|0|0|0|N|O|1993-08-01|1993-08-01|1993-08-01|NONE|AIR|initial|\n')
(data/'baseline-counts.properties').write_text('orders=1\nlineitems=1\norder_deletes=0\nlineitem_deletes=0\n')
events=[]
def order(action,priority='2-HIGH',date='1993-08-01'):
 events.append([2,'orders',action,1,'',priority,date,'',''])
def line(action,number,commit='1993-08-01',receipt='1993-08-05'):
 events.append([2,'lineitem',action,1,number,'','',commit,receipt])
line('INSERT',1);line('INSERT',1);order('INSERT');line('INSERT',2)
line('DELETE',1,'9999-01-01','0001-01-01') # Delete payload ignored; recover stored identity.
line('INSERT',2,'1993-08-05','1993-08-05');line('DELETE',1)
line('INSERT',3);order('INSERT','1-URGENT');order('INSERT','1-URGENT','1993-10-01')
order('INSERT','1-URGENT');order('DELETE','5-LOW','0001-01-01');order('INSERT','5-LOW')
line('INSERT',3,'1993-08-02','1993-08-06');line('DELETE',3,'9999-01-01','0001-01-01')
order('DELETE');order('DELETE');line('INSERT',4)
order('INSERT','2-HIGH','1993-10-01');order('INSERT','2-HIGH','1993-09-30')
order('INSERT','2-HIGH','1993-07-01');order('INSERT','2-HIGH','1993-06-30')
line('DELETE',4);order('INSERT');order('INSERT')
header=['phase','relation','operation','orderKey','lineNumber','priority','orderDate','commitDate','receiptDate']
for path in [data/'performance-workload.tsv',phased/'workload.tsv']:
 with path.open('w') as f:
  w=csv.writer(f,delimiter='\t',lineterminator='\n');w.writerow(header);w.writerows(events)
db=sqlite3.connect(':memory:');db.executescript('CREATE TABLE orders(o_orderkey INTEGER PRIMARY KEY,o_orderpriority TEXT,o_orderdate TEXT); CREATE TABLE lineitem(l_orderkey INTEGER,l_linenumber INTEGER,l_commitdate TEXT,l_receiptdate TEXT,PRIMARY KEY(l_orderkey,l_linenumber));')
db.execute('INSERT INTO orders VALUES (501,?,?)',('3-MEDIUM','1993-06-30'))
db.execute('INSERT INTO lineitem VALUES (501,1,?,?)',('1993-08-01','1993-08-01'))
counts=dict(order_upserts=0,order_deletes=0,line_upserts=0,line_deletes=0);manifest=[]
def snap(n):
 rows=list(db.execute(QUERY));text=''.join('%s\t%d\n'%r for r in rows)
 (sql/('expected-%d.tsv'%n)).write_text(text)
 manifest.append(dict(prefix=n,**counts,result=dict(rows)));return text
initial=snap(0)
for n,e in enumerate(events,1):
 _,rel,op,key,number,priority,date,commit,receipt=e
 if rel=='orders':
  if op=='INSERT':db.execute('INSERT OR REPLACE INTO orders VALUES (?,?,?)',(key,priority,date));counts['order_upserts']+=1
  else:db.execute('DELETE FROM orders WHERE o_orderkey=?',(key,));counts['order_deletes']+=1
 else:
  if op=='INSERT':db.execute('INSERT OR REPLACE INTO lineitem VALUES (?,?,?,?)',(key,number,commit,receipt));counts['line_upserts']+=1
  else:db.execute('DELETE FROM lineitem WHERE l_orderkey=? AND l_linenumber=?',(key,number));counts['line_deletes']+=1
 final=snap(n)
with (sql/'checkpoints.tsv').open('w') as f:
 w=csv.writer(f,delimiter='\t',lineterminator='\n');w.writerow(['prefix',*counts])
 for r in manifest:w.writerow([r['prefix'],*[r[c] for c in counts]])
for phase,text in [(0,initial),(1,initial),(2,final)]: (phased/('expected-phase-%d.tsv'%phase)).write_text(text)
metadata=dict(events=len(events),sqlite_version=sqlite3.sqlite_version,query=QUERY,workload_sha256=hashlib.sha256((data/'performance-workload.tsv').read_bytes()).hexdigest(),snapshots=manifest)
(root/'metadata.json').write_text(json.dumps(metadata,indent=2)+'\n')
print('REFERENCE CASES SQL READY:',len(events),'events;',len(manifest),'prefixes; phase 1 empty')
