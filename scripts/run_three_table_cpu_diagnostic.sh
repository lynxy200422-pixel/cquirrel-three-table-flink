#!/bin/sh
set -eu
cd "$(dirname "$0")/.."
trial=${1:-three-table-cpu-diagnostic}
rounds=${2:-1}
# Fail early if Docker Desktop is stopped.
docker info >/dev/null
docker start cquirrel-env >/dev/null
file=src/main/java/org/hkust/mycquirrel/Q4ThreeTableCpuExperiment.java
docker cp "$file" "cquirrel-env:/root/my-cquirrel/$file"
docker exec -w /root/my-cquirrel -e MAVEN_OPTS=-Xmx4g cquirrel-env sh -ec '
    export JAVA_HOME=/usr/lib/jvm/java-8-openjdk-amd64
    /opt/maven/bin/mvn -q package
    /opt/maven/bin/mvn -q exec:java -Dexec.cleanupDaemonThreads=false \
        -Dexec.mainClass=org.hkust.mycquirrel.Q4ThreeTableCpuExperiment \
        -Dexec.args="data/three-table-cpu-long-sf1-input data/$1 $2 1 diagnostic"
' sh "$trial" "$rounds"
