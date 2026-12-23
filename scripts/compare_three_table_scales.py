"""Write the matched scale comparison table from verified per-scale summaries."""
import csv
import sys
from pathlib import Path

small, big, dest = map(Path,sys.argv[1:])
def read(path):
    rows = list(csv.DictReader((path/'summary.csv').open()))
    assert [int(r['logical_cpus']) for r in rows] == [1,2,4]
    return rows
table=[]
for label,root in [('0.1',small),('1',big)]:
    batch = float((root/'batch-finish-epoch.txt').read_text()) - float((root/'batch-start-epoch.txt').read_text())
    for row in read(root):
        table.append({'scale':label, **row, 'batch_wall_seconds':batch})
with dest.open('w') as f:
    writer=csv.DictWriter(f,fieldnames=list(table[0]))
    writer.writeheader()
    writer.writerows(table)
for row in table:
    print(row['scale'], row['logical_cpus'], f"{float(row['median_updates_per_second'])/1e4:.2f} 万/s",
          f"{float(row['speedup_vs_1']):.2f}x", f"{float(row['median_job_wall_seconds']):.2f}s/job",
          f"{row['batch_wall_seconds']:.1f}s/batch")
