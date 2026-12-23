#!/bin/sh
# Host runner. Assumes the named container already has both generated inputs.
set -eu
root=$1
container=${2:-cquirrel-env}
run() {
    scale=$1
    dest="$root/outputs/q4-three-table-cpu-long-$scale"
    input="data/three-table-cpu-long-$scale-input"
    output="data/three-table-cpu-long-$scale-formal"
    mkdir -p "$dest"
    for file in metadata.json points.txt expected-0.tsv expected-30000.tsv expected-3030000.tsv; do
        docker cp "$container:/root/my-cquirrel/$input/$file" "$dest/"
    done
    docker exec -w /root/my-cquirrel "$container" sha256sum "$input/updates.tsv" > "$dest/updates.sha256"
    python3 -c 'import time; print(time.time())' > "$dest/batch-start-epoch.txt"
    docker exec -w /root/my-cquirrel -e MAVEN_OPTS=-Xmx4g "$container" sh -ec '
        export JAVA_HOME=/usr/lib/jvm/java-8-openjdk-amd64
        /opt/maven/bin/mvn -q exec:java -Dexec.cleanupDaemonThreads=false             -Dexec.mainClass=org.hkust.mycquirrel.Q4ThreeTableCpuExperiment             -Dexec.args="$1 $2 5"
    ' sh "$input" "$output" > "$dest/run.log" 2>&1
    python3 -c 'import time; print(time.time())' > "$dest/batch-finish-epoch.txt"
    docker cp "$container:/root/my-cquirrel/$output/." "$dest/"
    python3 "$root/work/q4-three-table/scripts/summarize_three_table_cpu.py" "$dest" > "$dest/recheck.json"
}
run sf1
run sf01
python3 "$root/work/q4-three-table/scripts/compare_three_table_scales.py"     "$root/outputs/q4-three-table-cpu-long-sf01" "$root/outputs/q4-three-table-cpu-long-sf1"     "$root/outputs/Q4-three-table-long-scale-comparison.csv"
