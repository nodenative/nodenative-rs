#!/bin/bash
# Compares the DuckDbPublisher node: crates/duckdb/benches/publisher.rs is the mirror of
# samples/duckdb_publisher_benchmark.cpp of nodenative, the same cases and output, but `copy` (the files of the node,
# not in Rust yet).
#
#   bench/duckdb_publisher.sh [TURNS] [RESULTS.tsv]
#
# CPP_DUCKPUB is the C++ program, built by nodenative's CMake with DuckDB: ../nodenative/out/cmake/
# duckdb_publisher_benchmark by default. Each program runs its cases ROUNDS times (3) and prints the median of each:
# ns per row and per batch, or the p50 and p99 of the latency in ns. CASE: only the cases whose name has it (latest,
# 4096, latency). This script runs the programs in turns, so that a change of the machine's speed hits both, and
# prints the median of the turns. RUST is the Rust program, built by the script if not given (DUCK_LIB: the folder of
# DuckDB's library, which cargo gives). Refuses a busy machine: it gives wrong numbers. FORCE=1 runs anyway.
set -euo pipefail
cd "$(dirname "$0")/.."
turns=${1:-3}
results=${2:-}
rounds=${ROUNDS:-3}
filter=${CASE:-}
cpp=${CPP_DUCKPUB:-../nodenative/out/cmake/duckdb_publisher_benchmark}
if [ ! -x "$cpp" ]; then
  echo "no C++ program $cpp: build duckdb_publisher_benchmark in nodenative, or set CPP_DUCKPUB" >&2
  exit 2
fi

rust=${RUST:-}
duck_lib=${DUCK_LIB:-}
if [ -z "$rust" ] || [ -z "$duck_lib" ]; then
  echo "building" >&2
  built=$(cargo bench -q -p nodenative-duckdb --bench publisher --no-run --message-format=json 2>/dev/null)
  rust=${rust:-$(sed -n 's/.*"executable":"\([^"]*\)".*/\1/p' <<<"$built" | tail -1)}
  # The folder that cargo puts on the loader's path when it runs the program: that of libduckdb-sys's library
  duck_lib=${duck_lib:-$(grep '"reason":"build-script-executed"' <<<"$built" | grep libduckdb-sys |
    sed -n 's/.*"linked_paths":\["native=\([^"]*\)".*/\1/p')}
fi

load() { uptime | sed 's/.*load average[s]*: *//; s/[ ,].*//'; }
if [ -z "${FORCE:-}" ] && awk "BEGIN { exit !($(load) > 3) }"; then
  echo "the machine is busy (load $(load)): the numbers would be wrong. FORCE=1 runs anyway." >&2
  exit 1
fi

# The rows of a program's summary: program, turn, case, ns per row (the latency: ns), ns per batch
rows() {
  awk -v program="$1" -v turn="$2" '
    /^median of/ { summary = 1; next }
    summary && / ns per row / { print program "\t" turn "\t" $1 " " $2 "\t" $3 "\t" $(NF - 3) }
    summary && /^latency / {
      print program "\t" turn "\tlatency p50\t" $3 "\t"
      print program "\t" turn "\tlatency p99\t" $(NF - 1) "\t"
    }'
}

raw=$(mktemp)
trap 'rm -f "$raw"' EXIT
for ((turn = 1; turn <= turns; turn++)); do
  echo "turn $turn of $turns, load $(load)" >&2
  programs=(cpp rust)
  for ((i = 0; i < 2; i++)); do
    program=${programs[(i + turn) % 2]} # another one is first in each turn
    case $program in
    cpp) "$cpp" "$rounds" "$filter" 2>/dev/null | rows cpp "$turn" >>"$raw" ;;
    rust)
      DYLD_LIBRARY_PATH=$duck_lib LD_LIBRARY_PATH=$duck_lib ROUNDS=$rounds CASE=$filter "$rust" |
        rows rust "$turn" >>"$raw"
      ;;
    esac
  done
done
echo "load $(load) at the end" >&2
[ -n "$results" ] && { printf 'program\tturn\tcase\tns_per_row\tns_per_batch\n'; cat "$raw"; } >"$results"

# The median of each case over the turns, a column per program, the cases in the order they first come
awk -F'\t' '
  function median(key, m,    i, j, t) {
    for (i = 1; i <= m; i++) sorted[i] = value[key, i]
    for (i = 2; i <= m; i++)
      for (j = i; j > 1 && sorted[j - 1] > sorted[j]; j--) {
        t = sorted[j]; sorted[j] = sorted[j - 1]; sorted[j - 1] = t
      }
    return sorted[int((m + 1) / 2)]
  }
  {
    if (!($3 in seen)) { seen[$3] = 1; order[++cases] = $3 }
    key = $1 SUBSEP $3
    n[key]++
    value[key, n[key]] = $4 + 0
  }
  END {
    printf "%-12s %12s %12s %8s   (ns per row; latency: ns)\n", "median of", "cpp", "rust", "rust/cpp"
    for (c = 1; c <= cases; c++) {
      cpp = median("cpp" SUBSEP order[c], n["cpp" SUBSEP order[c]])
      if (n["rust" SUBSEP order[c]] == 0) { printf "%-12s %12.1f %12s\n", order[c], cpp, "-"; continue }
      rust = median("rust" SUBSEP order[c], n["rust" SUBSEP order[c]])
      printf "%-12s %12.1f %12.1f %8.2f\n", order[c], cpp, rust, rust / cpp
    }
  }' "$raw"
