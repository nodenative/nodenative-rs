#!/bin/bash
# Compares the engines of the Rust and the C++ nodenative: the latency of one message and the throughput, to a node
# on the same thread and through a Disruptor node to another thread; datagrams to a reader that polls or watches its
# socket, and the CPU of an idle reader (Rust only).
# crates/nodenative/benches/engine.rs is the mirror of samples/engine_benchmark.cpp: the same message, cases and
# tables.
#
#   bench/engine.sh [ROUNDS] [RESULTS.tsv]
#
# MESSAGES is the count of each latency case (default 100000; the throughput sends 10 times more). CPP_ENGINE is the
# C++ program, built by nodenative's CMake: ../nodenative/out/cmake/engine_benchmark. Runs the programs in turns, so
# that a change of the machine's speed hits both, and prints the median of the rounds for each value. RUST_BEFORE is a
# Rust program built before a change: a third one in the turns, `rust-before`. Refuses a busy machine: it gives wrong
# numbers. FORCE=1 runs anyway.
set -euo pipefail
cd "$(dirname "$0")/.."
rounds=${1:-5}
results=${2:-}
messages=${MESSAGES:-100000}
cpp=${CPP_ENGINE:-../nodenative/out/cmake/engine_benchmark}
if [ ! -x "$cpp" ]; then
  echo "no C++ program $cpp: build engine_benchmark in nodenative, or set CPP_ENGINE" >&2
  exit 2
fi

echo "building" >&2
rust=$(cargo bench -q -p nodenative --bench engine --no-run --message-format=json 2>/dev/null |
  sed -n 's/.*"executable":"\([^"]*\)".*/\1/p' | tail -1)

load=$(uptime | sed 's/.*load average[s]*: *//; s/[ ,].*//')
if [ -z "${FORCE:-}" ] && awk "BEGIN { exit !($load > 3) }"; then
  echo "the machine is busy (load $load): the numbers would be wrong. FORCE=1 runs anyway." >&2
  exit 1
fi

# The rows of a table: program, round, table (latency, throughput or idle), case, and its four values
rows() {
  awk -v program="$1" -v round="$2" '
    /^Latency/ { table = "latency"; next }
    /^Throughput/ { table = "throughput"; next }
    /^Idle/ { table = "idle"; next }
    NF < 5 || $1 == "p50" || $1 == "ns/pub" || $1 == "%" { next }
    {
      name = $0
      sub(/ +[^ ]+ +[^ ]+ +[^ ]+ +[^ ]+ *$/, "", name)
      last = $NF
      sub(/%$/, "", last)
      print program "\t" round "\t" table "\t" name "\t" $(NF - 3) "\t" $(NF - 2) "\t" $(NF - 1) "\t" last
    }'
}

raw=$(mktemp)
trap 'rm -f "$raw"' EXIT
for ((round = 1; round <= rounds; round++)); do
  echo "round $round of $rounds, load $(uptime | sed 's/.*load average[s]*: *//; s/[ ,].*//')" >&2
  programs=(cpp rust ${RUST_BEFORE:+rust-before})
  count=${#programs[@]}
  for ((i = 0; i < count; i++)); do
    program=${programs[(i + round) % count]} # another one is first in each round
    case $program in
    cpp) "$cpp" "$messages" | rows cpp "$round" >>"$raw" ;;
    rust) "$rust" "$messages" | rows rust "$round" >>"$raw" ;;
    rust-before) "$RUST_BEFORE" "$messages" | rows rust-before "$round" >>"$raw" ;;
    esac
  done
done
[ -n "$results" ] && { printf 'program\tround\ttable\tcase\tv1\tv2\tv3\tv4\n'; cat "$raw"; } >"$results"

# The median of each value over the rounds, in the order of the first round
awk -F'\t' '
  {
    key = $3 "\t" $1 "\t" $4
    if (!(key in n)) order[++keys] = key
    n[key]++
    for (v = 1; v <= 4; v++) value[key, v, n[key]] = $(4 + v)
  }
  END {
    for (pass = 1; pass <= 3; pass++) {
      table = pass == 1 ? "latency" : pass == 2 ? "throughput" : "idle"
      if (pass == 1) split("p50 p99 p99.9 max", head, " ")
      else if (pass == 2) split("ns/pub ns/msg M_msg/s handled%", head, " ")
      else split("%core user_ms sys_ms ms", head, " ")
      printf "\n%-10s %-11s %-40s %9s %9s %9s %9s\n", table, "", "median of the rounds", head[1], head[2], head[3],
        head[4]
      for (k = 1; k <= keys; k++) {
        key = order[k]
        split(key, part, "\t")
        if (part[1] != table) continue
      line = sprintf("%-10s %-11s %-40s", "", part[2], part[3])
      for (v = 1; v <= 4; v++) {
        count = n[key]
        for (i = 1; i <= count; i++) sorted[i] = value[key, v, i] + 0
        for (i = 2; i <= count; i++)
          for (j = i; j > 1 && sorted[j - 1] > sorted[j]; j--) { t = sorted[j]; sorted[j] = sorted[j - 1]; sorted[j - 1] = t }
        line = line sprintf(" %9s", sorted[int((count + 1) / 2)])
      }
      print line
      }
    }
  }' "$raw"
