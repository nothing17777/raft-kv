#!/bin/sh
# Throughput, latency and failover time of a three-process cluster on 127.0.0.1.
# usage: bench.sh BUILD_DIR
set -eu
build=$1
base=${BASE_PORT:-17500}
ports="$base,$((base + 1)),$((base + 2))"
dir=$(mktemp -d)
pid0="" pid1="" pid2=""

stop_all() {
  for p in $pid0 $pid1 $pid2; do kill -9 "$p" 2>/dev/null || true; done
  wait 2>/dev/null || true
  pid0="" pid1="" pid2=""
}
trap 'stop_all; rm -rf "$dir"' EXIT INT TERM

start() { # node, extra flag
  "$build/raftkv-server" --id "$1" --ports "$ports" --data "$dir/n$1" ${2:-} > "$dir/n$1.log" 2>&1 &
  eval "pid$1=$!"
}
cli() { "$build/raftkv-cli" --ports "$ports" "$@"; }
now_ms() { perl -MTime::HiRes=time -e 'printf "%.0f\n", time * 1000'; }

for mode in "" --weak-sync; do
  echo "== servers: ${mode:-full sync (default)}"
  rm -rf "$dir"/n*
  start 0 $mode; start 1 $mode; start 2 $mode
  cli put warm up > /dev/null
  cli bench-put 1000 1
  cli bench-put 5000 16
  cli bench-put 5000 64
  cli bench-get 20000 16
  stop_all
done

echo "== failover: kill -9 the leader, time until the next put succeeds (10 trials)"
rm -rf "$dir"/n*
start 0; start 1; start 2
cli put warm up > /dev/null
times=""
trial=0
while [ $trial -lt 10 ]; do
  sleep 1
  leader=$(cli status | awk '/: leader/ { sub(":", "", $2); print $2; exit }')
  eval "victim=\$pid$leader"
  begin=$(now_ms)
  kill -9 "$victim"
  wait "$victim" 2>/dev/null || true
  cli put trial "$trial" > /dev/null
  times="$times $(($(now_ms) - begin))"
  start "$leader"
  trial=$((trial + 1))
done
echo "ms:$times"
echo "$times" | tr ' ' '\n' | grep . | sort -n |
  awk '{ v[NR] = $1 } END { printf "min %d ms, median %.0f ms, max %d ms\n", v[1], (v[5] + v[6]) / 2, v[NR] }'
