"""Recheck CPU run evidence and summarize the five repetitions at each CPU count."""
import csv
import json
import statistics
import sys
from pathlib import Path

root = Path(sys.argv[1])
metadata = json.loads((root/'metadata.json').read_text())
results = list(csv.DictReader((root/'results.csv').open()))
assert len(results) == 15
summary = []
base = previous = None
for p in (1, 2, 4):
    rows = [r for r in results if int(r['logical_cpus']) == p]
    assert {int(r['round']) for r in rows} == set(range(1, 6))
    rates = []
    for row in rows:
        d = root/f"r{row['round']}-p{p}"
        for phase,n in enumerate([0,*metadata['points']]):
            assert (d/f'snapshot-phase-{phase}.tsv').read_bytes() == (root/f'expected-{n}.tsv').read_bytes()
        for operator in ('route','customer','orders','root','distinct'):
            for subtask in range(p):
                mask = next(s.split(':',1)[1].strip()
                            for s in (d/f'cpu-{operator}-{subtask}.txt').read_text().splitlines()
                            if s.startswith('Cpus_allowed_list:'))
                assert mask == ('0' if p==1 else f'0-{p-1}')
        elapsed = int((d/'phase-2-ready').read_text()) - int((d/'start-nanos.txt').read_text())
        assert elapsed == int(row['elapsed_ns']) > 0
        assert int(row['updates']) == metadata['measured']
        rate = int(row['updates'])*1e9/elapsed
        assert abs(rate-float(row['updates_per_second'])) < 1e-6
        rates.append(rate)
    wall = [int(r['job_wall_ns'])/1e9 for r in rows if r.get('job_wall_ns')]
    rate = statistics.median(rates)
    if base is None:
        base = rate
    summary.append(dict(logical_cpus=p,repetitions=len(rows),median_updates_per_second=rate,
        min_updates_per_second=min(rates),max_updates_per_second=max(rates),
        median_measured_seconds=metadata['measured']/rate,
        speedup_vs_1=rate/base,growth_pct_vs_1=100*(rate/base-1),
        growth_pct_vs_previous=100*(rate/previous-1) if previous else None,
        median_job_wall_seconds=statistics.median(wall) if wall else None,
        sum_job_wall_seconds=sum(wall) if wall else None))
    previous = rate
with (root/'summary.csv').open('w') as f:
    writer = csv.DictWriter(f,fieldnames=list(summary[0]))
    writer.writeheader()
    writer.writerows(summary)
print(json.dumps(summary,indent=2))
