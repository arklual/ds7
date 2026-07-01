#!/usr/bin/env bash
# Runs the 7 required benchmark runs (hw.md §11.2) and writes benchmarks/results.csv.
#   Part A: throughput vs live nodes (5, 4, 3 live), 100% put, threads=100, totalOps=10000.
#   Part B: failover time vs election timeout (150-300 vs 500-1000).
#   Part C: cost of persistence (fsync on vs off).
# Each cluster lifecycle uses its own data dir so recovery/state never leaks between runs.
set -u
PROJ="$(cd "$(dirname "$0")/.." && pwd)"
JAR="$PROJ/target/ds7-0.0.1-SNAPSHOT.jar"
DATA="$PROJ/data-bench"
CSV="$PROJ/benchmarks/results.csv"
PEERS="n1=localhost:19001,n2=localhost:19002,n3=localhost:19003,n4=localhost:19004,n5=localhost:19005"
PUTS="${PUTS:-10000}"
THREADS="${THREADS:-100}"

JAVA="$(/usr/libexec/java_home -v 21 2>/dev/null)/bin/java"
[ -x "$JAVA" ] || JAVA=java
port_of() { echo $((19000 + ${1#n})); }
cli() { "$JAVA" -jar "$JAR" cli --peers="$PEERS" --data-dir="$DATA" --jar="$JAR" --fsync="$1" \
        --election-min="$2" --election-max="$3" "${@:4}"; }

start_cluster() { # fsync emin emax
  local fsync=$1 emin=$2 emax=$3
  rm -rf "$DATA"; mkdir -p "$DATA"
  for id in n1 n2 n3 n4 n5; do
    "$JAVA" -jar "$JAR" node --id="$id" --port="$(port_of "$id")" --data-dir="$DATA" \
        --peers="$PEERS" --fsync="$fsync" --election-min="$emin" --election-max="$emax" \
        > "$DATA/$id.out" 2>&1 &
  done
}
stop_cluster() { pkill -f "ds7-0.0.1-SNAPSHOT.jar node" 2>/dev/null; sleep 1; }
wait_leader() { # fsync emin emax
  for _ in $(seq 1 20); do
    if cli "$1" "$2" "$3" leader 2>/dev/null | grep -q "=> leader:"; then return 0; fi
    sleep 1
  done
  echo "WARN: no leader elected"; return 1
}
trap stop_cluster EXIT

rm -f "$CSV"

echo "############ PART A — throughput vs live nodes (fsync on, 150-300) ############"
start_cluster on 150 300; sleep 3; wait_leader on 150 300
cli on 150 300 bench --puts "$PUTS" --threads "$THREADS" --part A --scenario live-5
# kill two non-leaders one at a time
LEADER=$(cli on 150 300 leader | awk '/=> leader:/ {print $3}')
for victim in n5 n4 n3 n2 n1; do
  if [ "$victim" != "$LEADER" ]; then cli on 150 300 killNode "$victim"; KILLED1=$victim; break; fi
done
sleep 3; wait_leader on 150 300
cli on 150 300 bench --puts "$PUTS" --threads "$THREADS" --part A --scenario live-4
LEADER=$(cli on 150 300 leader | awk '/=> leader:/ {print $3}')
for victim in n5 n4 n3 n2 n1; do
  if [ "$victim" != "$LEADER" ] && [ "$victim" != "$KILLED1" ]; then cli on 150 300 killNode "$victim"; break; fi
done
sleep 3; wait_leader on 150 300
cli on 150 300 bench --puts "$PUTS" --threads "$THREADS" --part A --scenario live-3
stop_cluster

echo "############ PART B — failover vs election timeout ############"
start_cluster on 150 300; sleep 3; wait_leader on 150 300
cli on 150 300 benchFailover --scenario failover-150-300
stop_cluster
start_cluster on 500 1000; sleep 3; wait_leader on 500 1000
cli on 500 1000 benchFailover --scenario failover-500-1000
stop_cluster

echo "############ PART C — cost of persistence (fsync on vs off) ############"
start_cluster on 150 300; sleep 3; wait_leader on 150 300
cli on 150 300 bench --puts "$PUTS" --threads "$THREADS" --part C --scenario fsync-on
stop_cluster
start_cluster off 150 300; sleep 3; wait_leader off 150 300
cli off 150 300 bench --puts "$PUTS" --threads "$THREADS" --part C --scenario fsync-off
stop_cluster

echo "############ DONE — results in $CSV ############"
cat "$CSV"
