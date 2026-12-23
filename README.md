# Cquirrel Three-Table Query Maintenance on Apache Flink

A query-specific implementation of Cquirrel-style incremental maintenance for a three-table extension of TPC-H Q4. The project uses Apache Flink 1.11.2 without modifying Flink.

The main query joins **Customer, Orders, and Lineitem**. Customer eligibility changes propagate through Orders to Lineitem, and a per-priority distinct aggregate maintains the number of qualifying orders. Earlier two-table Q4 implementations are retained for reference.

## Query

Count orders by priority when:

- The customer belongs to the `BUILDING` market segment.
- The order date is in the third quarter of 1993.
- At least one line item has a commit date earlier than its receipt date.

```sql
SELECT o.o_orderpriority, COUNT(*) AS order_count
FROM orders o
JOIN customer c ON c.c_custkey = o.o_custkey
WHERE c.c_mktsegment = 'BUILDING'
  AND o.o_orderdate >= '1993-07-01'
  AND o.o_orderdate < '1993-10-01'
  AND EXISTS (
      SELECT 1
      FROM lineitem l
      WHERE l.l_orderkey = o.o_orderkey
        AND l.l_commitdate < l.l_receiptdate
  )
GROUP BY o.o_orderpriority
ORDER BY o.o_orderpriority;
```

This is a custom three-table Q4 extension, not an unmodified TPC-H query.

## Algorithm and update semantics

The maintenance pipeline is:

```text
Customer eligibility
        |
        v
Orders eligibility, indexed by customer
        |
        v
Lineitem join additions and removals
        |
        v
COUNT DISTINCT(orderkey), grouped by order priority
```

These arrows indicate update propagation, opposite to the foreign-key reference direction.

The Customer leaf emits eligibility transitions. The Orders middle relation stores date-qualified orders, including orders whose customers are currently absent or ineligible. The Lineitem root retains filtered line items and produces join deltas when order eligibility or line membership changes. The aggregate tracks references per order so that multiple qualifying lines count as one order.

An `INSERT` is an upsert by identity; a `DELETE` removes the stored identity. Unknown deletes are no-ops. An order is identified by `orderkey`, and a line item by `(orderkey, linenumber)`.

**Scope constraints:**

- The customer foreign key is fixed for each order identity, including after deletion and reinsertion. Reassignment is rejected.
- Customer and order deletions do not cascade into other input tables.
- Updates must retain their order for each identity.
- Inputs are bounded replays. The project does not implement a general SQL compiler, stale-version conflict resolution, or verified checkpoint recovery.
- Snapshot comparisons concern the result after a complete update prefix; cross-key intermediate outputs need not follow a global input order.

## Requirements

Tested with:

- Java 8u452
- Apache Maven 3.6.3
- Apache Flink 1.11.2, resolved by Maven
- Python 3 with its standard-library SQLite module
- Linux with `taskset` and `/proc` for CPU-affinity experiments

A separately installed Flink cluster is not required for the local experiments. Set `JAVA_HOME` to a Java 8 installation. Maven needs access to its dependencies or an existing dependency cache.

The original measurements used an x86_64 Linux container on an arm64 Mac, with 15 visible logical CPUs and approximately 7.75 GiB of memory. CPU-affinity experiments must run inside Linux, not directly on macOS.

## Quick start: correctness without TPC-H data

Run from the project root:

```sh
mkdir -p data
python3 scripts/q4_three_table_cases.py data/customer-smoke

mvn clean package

for p in 1 2 4; do
  mvn exec:java \
    -Dexec.cleanupDaemonThreads=false \
    -Dexec.mainClass=org.hkust.mycquirrel.Q4ThreeTableValidation \
    -Dexec.args="data/customer-smoke data/customer-results-p${p} ${p}" \
    || exit 1
done
```

Use fresh input/output directory names on subsequent runs. The generators and validators intentionally refuse to overwrite existing output directories.

This runs five customer-update prefixes at each parallelism level. The cases cover eligibility removal and restoration, customer deletion, duplicate qualifying lines, date boundaries, and an unaffected second customer. All 15 snapshots are expected to match SQLite.

A source-package rebuild in a new container directory passed these 15 checks using the existing Java installation and Maven cache.

## Prepare TPC-H input tables

Raw TPC-H data, generated workloads, and Maven build output are not included in the source package. Obtain/build TPC-H `dbgen` separately; the experiments used version 2.14.0.

For SF 0.1, arrange the generated files as:

```text
data/tpch-sf01/orders.tbl
data/tpch-sf01/lineitem.tbl
data/tpch-customer-sf01/customer.tbl
```

For SF 1:

```text
data/tpch-sf1/customer.tbl
data/tpch-sf1/orders.tbl
data/tpch-sf1/lineitem.tbl
```

With `dbgen` and `dists.dss` available in a separate generation directory, use `dbgen -s 0.1 -T o` to generate Orders and Lineitem, and `dbgen -s 0.1 -T c` for Customer. Use `-s 1` for SF 1. Move the resulting files into the locations above. Generate different scales in separate directories.

| Scale | Customers | Orders | Line items |
|---|---:|---:|---:|
| SF 0.1 | 15,000 | 150,000 | 600,572 |
| SF 1 | 150,000 | 1,500,000 | 6,001,215 |

## Random-prefix SQL validation

```sh
python3 scripts/q4_three_table_sf.py \
  data/tpch-sf01 \
  data/tpch-customer-sf01/customer.tbl \
  data/three-table-validation

for p in 1 2 4; do
  MAVEN_OPTS=-Xmx3g mvn exec:java \
    -Dexec.cleanupDaemonThreads=false \
    -Dexec.mainClass=org.hkust.mycquirrel.Q4ThreeTableValidation \
    -Dexec.args="data/three-table-validation data/validation-results-p${p} ${p}" \
    || exit 1
done
```

The generator creates 600 updates, 200 per table, using seed `20261115`. Ten randomly selected prefixes and the initial snapshot are compared against independent SQLite results at parallelism 1, 2, and 4. The recorded experiment passed all 33 snapshots.

This is a custom workload biased toward initially qualifying records, not the official TPC-H refresh stream. Inputs include upserts, deletes, and updates that do not change the output.

## Maintenance efficiency

Compare incremental maintenance with a handwritten Flink baseline that rescans all three relations after every update:

```sh
python3 scripts/q4_three_table_sf.py \
  data/tpch-sf01 \
  data/tpch-customer-sf01/customer.tbl \
  data/maintenance-input \
  201 501

MAVEN_OPTS=-Xmx4g mvn exec:java \
  -Dexec.cleanupDaemonThreads=false \
  -Dexec.mainClass=org.hkust.mycquirrel.Q4ThreeTableMaintenance \
  -Dexec.args="data/maintenance-input data/maintenance-results"
```

Both methods use one logical CPU, 201 warm-up updates, and 501 measured updates, with five fresh jobs per method and alternating execution order. Initial loading is excluded. All three phase snapshots are checked against SQLite.

Recorded SF 0.1 results:

| Method | Median measured time | Five-run range |
|---|---:|---:|
| Incremental maintenance | 8.37 ms | 6.69–46.56 ms |
| Full rescan per update | 35.74 s | 34.89–37.51 s |

The incremental interval is short and variable. This comparison demonstrates avoided rescanning; it is not a performance comparison with an optimized SQL engine.

## CPU scaling with a longer update batch

SF 0.1:

```sh
python3 scripts/q4_three_table_sf.py \
  data/tpch-sf01 \
  data/tpch-customer-sf01/customer.tbl \
  data/cpu-sf01-input \
  30000 3000000

MAVEN_OPTS=-Xmx4g mvn exec:java \
  -Dexec.cleanupDaemonThreads=false \
  -Dexec.mainClass=org.hkust.mycquirrel.Q4ThreeTableCpuExperiment \
  -Dexec.args="data/cpu-sf01-input data/cpu-sf01-results 5"
```

SF 1:

```sh
python3 scripts/q4_three_table_sf.py \
  data/tpch-sf1 \
  data/tpch-sf1/customer.tbl \
  data/cpu-sf1-input \
  30000 3000000 1

MAVEN_OPTS=-Xmx4g mvn exec:java \
  -Dexec.cleanupDaemonThreads=false \
  -Dexec.mainClass=org.hkust.mycquirrel.Q4ThreeTableCpuExperiment \
  -Dexec.args="data/cpu-sf1-input data/cpu-sf1-results 5"
```

The final generator argument `1` selects SF 1 size checks; omitting it selects SF 0.1.

The experiment runs five repetitions at each of 1, 2, and 4 logical CPUs, with operator parallelism set to the CPU count. Initial data is read from TSV files; warm-up and measured updates are parsed before timing. The controller verifies operator-thread affinity and restores the JVM's original CPU binding.

To run only eight logical CPUs with parallelism eight:

```sh
MAVEN_OPTS=-Xmx4g mvn exec:java \
  -Dexec.cleanupDaemonThreads=false \
  -Dexec.mainClass=org.hkust.mycquirrel.Q4ThreeTableCpuExperiment \
  -Dexec.args="data/cpu-sf1-input data/cpu-sf1-p8-results 5 1 8"
```

This requires CPUs 0–7 to be available. A container restricted to a different CPU mask needs an adjustment to the controller's CPU selection.

### Recorded throughput

Medians of five runs, in input updates per second:

| Scale | 1 CPU | 2 CPUs | 4 CPUs | 8 CPUs |
|---|---:|---:|---:|---:|
| SF 0.1 | 268,927 | 515,605 | 902,584 | Not measured |
| SF 1 | 241,255 | 337,597 | 783,772 | 950,208 |

The eight-CPU experiment was collected later than the 1–4 CPU sweep, so comparisons may be affected by JVM and host-state differences.

### Timing interpretation

Each run has initial-load, warm-up, and measured phases. The measured interval starts when the sources begin sending formal updates and ends when all completion markers reach the sink. It includes transmission, maintenance, and sink processing, but excludes initial loading, warm-up, and final snapshot checking/writing.

The input count includes updates that leave the result unchanged. Whole-job wall time is recorded separately. Completion markers are a local test protocol, not a Flink checkpoint mechanism.

Different scales use the same generation rule and seed but different candidate identities. Increasing SF does not mean that the exact same keys are replayed.

## Main source files

Java sources are under `src/main/java/org/hkust/mycquirrel/`.

| File | Purpose |
|---|---|
| `Q4ThreeTablePipeline.java` | Customer leaf, order routing, and Orders middle relation |
| `Q4LineitemRootFunction.java` | Filtered line index and join deltas |
| `Q4CountDistinctFunction.java` | Distinct order reference counts by priority |
| `Q4ThreeTableValidation.java` | Complete snapshot validation |
| `Q4ThreeTableCpuExperiment.java` | Phase coordination, timing, affinity checks, and diagnostics |
| `Q4ThreeTableFullScan.java` | Full-rescan baseline |
| `Q4ThreeTableMaintenance.java` | Five-run efficiency comparison |
| `scripts/q4_three_table_cases.py` | Small independent SQLite cases |
| `scripts/q4_three_table_sf.py` | Scaled workloads and SQLite snapshots |

Some host-side helper scripts assume the original Docker container name and directory layout. The direct Maven commands above are the portable project entry points.

## Limitations and future work

The implementation covers this fixed chain query. General query compilation, order customer-key reassignment, long-running state-growth analysis, and checkpoint/recovery validation remain outside its verified scope.

A single-round CPU/parallelism diagnostic found longer GC collection time in a slower two-CPU configuration. It is a diagnostic lead, not a demonstrated causal explanation. Repeated profiling, GC pause logs, and per-operator service measurements are useful next steps.

## References

- Qichen Wang et al. **Cquirrel: Continuous Query Processing over Acyclic Relational Schemas.** PVLDB 14(12), 2021, pp. 2667–2670. [DOI](https://doi.org/10.14778/3476311.3476315)
- Qichen Wang and Ke Yi. **Maintaining Acyclic Foreign-Key Joins under Updates.** SIGMOD 2020, pp. 1225–1239. [DOI](https://doi.org/10.1145/3318464.3380586)
- [Official Cquirrel release](https://github.com/hkustDB/Cquirrel-release), audited commit `501cfde6dc2968cfccee992ab4f298c499cc8028`
- [Official Cquirrel core](https://github.com/hkustDB/Cquirrel-core-release), audited commit `45f17f32a2da5a1d5f61104c8650bf11c3415032`

This repository is an independent student implementation of a fixed-query maintenance pipeline, not the official Cquirrel distribution.
