"""Verify diagnostic timing, SQL snapshots and affinity; append GC and partition evidence."""
import csv, sys
from pathlib import Path

root, expected_dir = map(Path,sys.argv[1:])
rows=list(csv.DictReader((root/'results.csv').open()))
points=[0,30000,3030000]
for row in rows:
    c,p,r=(int(row[k]) for k in ('logical_cpus','parallelism','round'))
    run=root/f'r{r}-c{c}-p{p}'
    for phase,n in enumerate(points):
        assert (run/f'snapshot-phase-{phase}.tsv').read_bytes()==(expected_dir/f'expected-{n}.tsv').read_bytes()
    mask='0' if c==1 else f'0-{c-1}'
    files=list(run.glob('cpu-*.txt'))
    assert len(files)==5*p
    for path in files:
        assert any(line.startswith('Cpus_allowed_list:') and line.split(':')[1].strip()==mask
                   for line in path.read_text().splitlines())
    duration=int((run/'phase-2-ready').read_text())-int((run/'start-nanos.txt').read_text())
    assert duration==int(row['elapsed_ns'])
    assert abs(int(row['updates'])*1e9/duration-float(row['updates_per_second'])) < 1e-6
    assert int(row['updates'])==3000000
    row.update(next(csv.DictReader((run/'gc.csv').open())))
    counters={x['counter']:int(x['count']) for x in csv.DictReader((run/'partition-inputs.csv').open())}
    for label in ('route','customer','middle-orders','middle-status'):
        values=[counters.get(f'{label}-{i}',0) for i in range(p)]
        row[label]='|'.join(map(str,values))
    assert sum(map(int,row['route'].split('|')))==sum(map(int,row['customer'].split('|')))==1000000
    assert sum(map(int,row['middle-orders'].split('|')))==1000000
    assert counters['root-lines-phase-2']==1000000
if not rows:
    raise AssertionError('No runs')
with (root/'diagnostic-summary.csv').open('w') as f:
    writer=csv.DictWriter(f,fieldnames=list(rows[0]))
    writer.writeheader()
    writer.writerows(rows)
for row in rows:
    print(row['logical_cpus'],row['parallelism'],f"{float(row['updates_per_second'])/1e4:.2f} 万/s",
          'gc',row['collection_ms'],'ms','orders partitions',row['middle-orders'])
