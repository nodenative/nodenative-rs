#!/bin/bash
# Compares the cost of a table of reference data: loading its CSV, reading its cells, its rows as records, and DuckDB.
# crates/core/benches/table.rs and crates/duckdb/benches/table.rs (add, query) are the mirror of
# samples/table_benchmark.cpp: the same table, cases and output.
#
#   bench/table.sh [TURNS] [RESULTS.tsv]
#
# CPP_TABLE is the C++ program, built by nodenative's CMake: ../nodenative/out/cmake/table_benchmark (with DuckDB, its
# default since PR 108). Each program runs its cases ROUNDS times (5) on ROWS rows (200000) and prints the median of
# each, in ns per row; this script runs them in turns, so that a change of the machine's speed hits all, and prints the
# median of the turns. RUST and RUST_DUCK are the Rust programs, built by the script if not given (DUCK_LIB: the folder
# of DuckDB's library, which cargo gives); RUST_BEFORE is one of the two built before a change: another one in the
# turns, `rust-before`. Refuses a busy machine: it gives wrong numbers. FORCE=1 runs anyway.
set -euo pipefail
cd "$(dirname "$0")/.."
turns=${1:-7}
results=${2:-}
rounds=${ROUNDS:-5}
rows=${ROWS:-200000}
cpp=${CPP_TABLE:-../nodenative/out/cmake/table_benchmark}
if [ ! -x "$cpp" ]; then
  echo "no C++ program $cpp: build table_benchmark in nodenative, or set CPP_TABLE" >&2
  exit 2
fi

rust=${RUST:-}
if [ -z "$rust" ]; then
  echo "building" >&2
  rust=$(cargo bench -q -p nodenative-core --bench table --no-run --message-format=json 2>/dev/null |
    sed -n 's/.*"executable":"\([^"]*\)".*/\1/p' | tail -1)
fi
rust_duck=${RUST_DUCK:-}
duck_lib=${DUCK_LIB:-}
if [ -z "$rust_duck" ] || [ -z "$duck_lib" ]; then
  echo "building the DuckDB bench" >&2
  built=$(cargo bench -q -p nodenative-duckdb --bench table --no-run --message-format=json 2>/dev/null)
  rust_duck=${rust_duck:-$(sed -n 's/.*"executable":"\([^"]*\)".*/\1/p' <<<"$built" | tail -1)}
  # The folder that cargo puts on the loader's path when it runs the program: that of libduckdb-sys's library
  duck_lib=${duck_lib:-$(grep '"reason":"build-script-executed"' <<<"$built" | grep libduckdb-sys |
    sed -n 's/.*"linked_paths":\["native=\([^"]*\)".*/\1/p')}
fi

load=$(uptime | sed 's/.*load average[s]*: *//; s/[ ,].*//')
if [ -z "${FORCE:-}" ] && awk "BEGIN { exit !($load > 3) }"; then
  echo "the machine is busy (load $load): the numbers would be wrong. FORCE=1 runs anyway." >&2
  exit 1
fi

# The rows of a program's table: program, turn, case, median (ns per row); and its bytes per row as the case `bytes`
rows() {
  awk -v program="$1" -v turn="$2" '
    /^table of / { sub(/ per row/, ""); print program "\t" turn "\tbytes\t" $NF }
    NF == 4 && $1 != "case" && $1 != "round" { print program "\t" turn "\t" $1 "\t" $2 }'
}

raw=$(mktemp)
trap 'rm -f "$raw"' EXIT
for ((turn = 1; turn <= turns; turn++)); do
  echo "turn $turn of $turns, load $(uptime | sed 's/.*load average[s]*: *//; s/[ ,].*//')" >&2
  programs=(cpp rust rust-duck ${RUST_BEFORE:+rust-before})
  count=${#programs[@]}
  for ((i = 0; i < count; i++)); do
    program=${programs[(i + turn) % count]} # another one is first in each turn
    case $program in
    cpp) "$cpp" "$rounds" "$rows" | rows cpp "$turn" >>"$raw" ;;
    rust) ROUNDS=$rounds ROWS=$rows "$rust" | rows rust "$turn" >>"$raw" ;;
    rust-duck)
      DYLD_LIBRARY_PATH=$duck_lib LD_LIBRARY_PATH=$duck_lib ROUNDS=$rounds ROWS=$rows "$rust_duck" |
        rows rust "$turn" >>"$raw"
      ;;
    rust-before)
      DYLD_LIBRARY_PATH=$duck_lib LD_LIBRARY_PATH=$duck_lib ROUNDS=$rounds ROWS=$rows "$RUST_BEFORE" |
        rows rust-before "$turn" >>"$raw"
      ;;
    esac
  done
done
[ -n "$results" ] && { printf 'program\tturn\tcase\tns_per_row\n'; cat "$raw"; } >"$results"

# The median of each case over the turns, a column per program, the cases in the order they first come
awk -F'\t' '
  {
    if (!($3 in seen)) { seen[$3] = 1; order[++cases] = $3 }
    if (!($1 in known)) { known[$1] = 1; programs[++count] = $1 }
    key = $1 SUBSEP $3
    n[key]++
    value[key, n[key]] = $4 + 0
  }
  END {
    line = sprintf("%-10s", "median of")
    for (p = 1; p <= count; p++) line = line sprintf(" %12s", programs[p])
    print line "   (ns per row; bytes per row)"
    for (c = 1; c <= cases; c++) {
      line = sprintf("%-10s", order[c])
      for (p = 1; p <= count; p++) {
        key = programs[p] SUBSEP order[c]
        m = n[key]
        if (m == 0) { line = line sprintf(" %12s", ""); continue }
        for (i = 1; i <= m; i++) sorted[i] = value[key, i]
        for (i = 2; i <= m; i++)
          for (j = i; j > 1 && sorted[j - 1] > sorted[j]; j--) {
            t = sorted[j]; sorted[j] = sorted[j - 1]; sorted[j - 1] = t
          }
        line = line sprintf(" %12s", sorted[int((m + 1) / 2)])
      }
      print line
    }
  }' "$raw"
