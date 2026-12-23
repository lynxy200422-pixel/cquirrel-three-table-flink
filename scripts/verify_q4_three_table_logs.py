"""Reconstruct each Flink snapshot from its changelog and compare to SQLite TSV."""
import sys
from pathlib import Path

root = Path(sys.argv[1])
points = [int(n) for n in (root/'points.txt').read_text().splitlines()]
checked = 0
for p in (1, 2, 4):
    jobs = root/f'three-table-sf01-validation-p{p}'
    for n in points:
        expected = dict(line.rsplit('\t', 1) for line in
                        (root/'expected'/f'expected-{n}.tsv').read_text().splitlines())
        actual = {}
        with (jobs/f'changelog-{n}.txt').open() as f:
            for line in f:
                priority, count = line.rstrip('\n').rsplit(' -> ', 1)
                if count == '0':
                    actual.pop(priority, None)
                else:
                    actual[priority] = count
        if actual != expected:
            raise AssertionError(f'p={p}, prefix={n}: {actual} != {expected}')
        checked += 1
print(f'{checked} Flink changelog snapshots match SQLite')
