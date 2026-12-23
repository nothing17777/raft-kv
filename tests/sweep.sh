#!/bin/sh
# Runs a range of simulator seeds split across parallel processes.
# usage: sweep.sh RAFTSIM TOTAL_SEEDS JOBS
set -eu
sim=$1 total=$2 jobs=$3
per=$(( (total + jobs - 1) / jobs ))
out=$(mktemp -d)
trap 'rm -rf "$out"' EXIT
pids=""
j=0
while [ $j -lt "$jobs" ]; do
  "$sim" --seed $((j * per + 1)) --count $per > "$out/$j" &
  pids="$pids $!"
  j=$((j + 1))
done
status=0
for pid in $pids; do wait "$pid" || status=1; done
cat "$out"/*
# Add up the counters from every process.
cat "$out"/* | awk '
  /^seeds / { for (i = 1; i <= NF; i++) { if ($i ~ /^runs/) runs += $(i-1); if ($i ~ /^failed/) failed += $(i-1) } }
  /^steps / || /^elections / {
    gsub(/,/, "")
    for (i = 1; i < NF; i++) {
      if ($i == "steps") steps += $(i+1)
      if ($i == "messages" && $(i-1) != "snapshot") messages += $(i+1)
      if ($i == "crashes") crashes += $(i+1)
      if ($i == "partitions") partitions += $(i+1)
      if ($i == "elections") elections += $(i+1)
      if ($i == "committed") committed += $(i+1)
      if ($i == "ops") ops += $(i+1)
    }
  }
  END { printf "TOTAL: %d seeds, %d failed; %.0f steps, %.0f messages, %.0f crashes, %.0f partitions, %.0f elections, %.0f commits, %.0f client ops\n",
        runs, failed, steps, messages, crashes, partitions, elections, committed, ops }'
exit $status
