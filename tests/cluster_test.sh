#!/bin/sh
# Three real server processes on 127.0.0.1: write, kill -9 the leader, keep writing,
# bring it back, then restart everything from disk.
# usage: cluster_test.sh BUILD_DIR
set -eu
build=$1
base=${BASE_PORT:-17400}
ports="$base,$((base + 1)),$((base + 2))"
dir=$(mktemp -d)
pid0="" pid1="" pid2=""

cleanup() {
  for p in $pid0 $pid1 $pid2; do kill -9 "$p" 2>/dev/null || true; done
  wait 2>/dev/null || true
  rm -rf "$dir"
}
trap cleanup EXIT INT TERM

start() {
  "$build/raftkv-server" --id "$1" --ports "$ports" --data "$dir/n$1" > "$dir/n$1.log" 2>&1 &
  eval "pid$1=$!"
}
cli() { "$build/raftkv-cli" --ports "$ports" "$@"; }
expect() {
  want=$1; shift
  got=$(cli "$@") || true
  if [ "$got" != "$want" ]; then
    echo "FAIL: $* printed '$got', wanted '$want'"
    cat "$dir"/n*.log
    exit 1
  fi
}
leader() { cli status | awk '/: leader/ { sub(":", "", $2); print $2; exit }'; }
# Waits until every node reports the same applied index.
wait_converged() {
  i=0
  while [ $i -lt 100 ]; do
    [ "$(cli status | grep -o 'applied=[0-9]*' | sort | uniq -c | awk '{ print $1 }')" = 3 ] && return 0
    sleep 0.1
    i=$((i + 1))
  done
  echo "FAIL: nodes did not converge"; cli status; exit 1
}

start 0; start 1; start 2
expect OK put name raft
expect raft get name
expect OK append name -kv
expect OK cas name raft-kv done

old=$(leader)
eval "kill -9 \$pid$old"
eval "wait \$pid$old" 2>/dev/null || true
echo "killed leader node $old"
expect done get name
expect OK put after failover
expect failover get after
new=$(leader)
[ "$new" != "$old" ] || { echo "FAIL: no new leader"; exit 1; }
echo "node $new took over"

start "$old"
wait_converged
echo "node $old caught up"

# Enough writes to force snapshots (the server compacts every 4096 entries).
cli bench-put 4500 16
kill -9 $pid0 $pid1 $pid2
wait 2>/dev/null || true
printf 'torn' >> "$dir/n0/wal"
start 0; start 1; start 2
expect done get name
expect failover get after
wait_converged
cli status
grep -q 'torn tail' "$dir/n0.log" || { echo "FAIL: torn tail not reported"; exit 1; }
echo "cluster test passed"
