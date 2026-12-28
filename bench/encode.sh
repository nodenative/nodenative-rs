#!/bin/bash
# Compares the cost of a message in the code of the network nodes, without their sockets: the encoding of a
# TcpPublisher, then the reading of a UdpSubscriber, of a message without SymbolIdOf fields and of one with three.
# crates/net/benches/encode.rs is the mirror of samples/net_encode_benchmark.cpp: the same messages, symbols and counts.
#
#   bench/encode.sh [TURNS] [RESULTS.tsv]
#
# CPP_ENCODE is the C++ program, built by nodenative's CMake: ../nodenative/out/cmake/net_encode_benchmark. Each program
# prints the median of ROUNDS rounds (25) of 1000 messages; this script runs them in turns, so that a change of the
# machine's speed hits all, and prints the median of the turns. RUST is the Rust program, built by the script if not
# given (a build with other RUSTFLAGS: aligned functions). RUST_BEFORE is a Rust program built before a change: a third
# one in the turns, `rust-before`. MODE=same runs both in the mode `same`: the subscriber's tables get the publisher's
# IDs. Refuses a busy machine: it gives wrong numbers. FORCE=1 runs anyway.
set -euo pipefail
cd "$(dirname "$0")/.."
turns=${1:-7}
results=${2:-}
rounds=${ROUNDS:-25}
cpp=${CPP_ENCODE:-../nodenative/out/cmake/net_encode_benchmark}
if [ ! -x "$cpp" ]; then
  echo "no C++ program $cpp: build net_encode_benchmark in nodenative, or set CPP_ENCODE" >&2
  exit 2
fi

rust=${RUST:-}
if [ -z "$rust" ]; then
  echo "building" >&2
  rust=$(cargo bench -q -p nodenative-net --bench encode --no-run --message-format=json 2>/dev/null |
    sed -n 's/.*"executable":"\([^"]*\)".*/\1/p' | tail -1)
fi

load=$(uptime | sed 's/.*load average[s]*: *//; s/[ ,].*//')
if [ -z "${FORCE:-}" ] && awk "BEGIN { exit !($load > 3) }"; then
  echo "the machine is busy (load $load): the numbers would be wrong. FORCE=1 runs anyway." >&2
  exit 1
fi

# The rows of a program's table: program, turn, message, encode (ns), read (ns)
rows() {
  awk -v program="$1" -v turn="$2" 'NF == 3 && $1 != "message" { print program "\t" turn "\t" $1 "\t" $2 "\t" $3 }'
}

raw=$(mktemp)
trap 'rm -f "$raw"' EXIT
for ((turn = 1; turn <= turns; turn++)); do
  echo "turn $turn of $turns, load $(uptime | sed 's/.*load average[s]*: *//; s/[ ,].*//')" >&2
  programs=(cpp rust ${RUST_BEFORE:+rust-before})
  count=${#programs[@]}
  for ((i = 0; i < count; i++)); do
    program=${programs[(i + turn) % count]} # another one is first in each turn
    case $program in
    cpp) "$cpp" "$rounds" ${MODE:+"$MODE"} | rows cpp "$turn" >>"$raw" ;;
    rust) ROUNDS=$rounds MODE=${MODE:-} "$rust" | rows rust "$turn" >>"$raw" ;;
    rust-before) ROUNDS=$rounds MODE=${MODE:-} "$RUST_BEFORE" | rows rust-before "$turn" >>"$raw" ;;
    esac
  done
done
[ -n "$results" ] && { printf 'program\tturn\tmessage\tencode_ns\tread_ns\n'; cat "$raw"; } >"$results"

# The median of each value over the turns, in the order of the first turn
awk -F'\t' '
  {
    key = $1 "\t" $3
    if (!(key in n)) order[++keys] = key
    n[key]++
    for (v = 1; v <= 2; v++) value[key, v, n[key]] = $(3 + v)
  }
  END {
    printf "%-12s %-8s %12s %12s\n", "median of", "message", "encode (ns)", "read (ns)"
    for (k = 1; k <= keys; k++) {
      key = order[k]
      split(key, part, "\t")
      line = sprintf("%-12s %-8s", part[1], part[2])
      for (v = 1; v <= 2; v++) {
        count = n[key]
        for (i = 1; i <= count; i++) sorted[i] = value[key, v, i] + 0
        for (i = 2; i <= count; i++)
          for (j = i; j > 1 && sorted[j - 1] > sorted[j]; j--) {
            t = sorted[j]; sorted[j] = sorted[j - 1]; sorted[j - 1] = t
          }
        line = line sprintf(" %12s", sorted[int((count + 1) / 2)])
      }
      print line
    }
  }' "$raw"
