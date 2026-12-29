#!/bin/bash
# Compares components of the Rust and the C++ nodenative: the same cases, the same harness.
#
#   bench/compare.sh [ROUNDS] [RESULTS.tsv]
#
# BENCHES chooses them: "dispatcher ring lvc symbols" without, latency, lvc_cycle, lvc_local, shm, uri_template and
# kdb_ipc too (uri_template links RE2 from the C++ build, out/cmake). NODENATIVE is the folder of the C++ sources,
# ../nodenative without. Builds four programs for each, and runs them in turns, so that a change of the machine's speed
# hits all of them. Prints the median of the rounds' medians, in nanoseconds for one operation. Refuses a busy machine:
# it gives wrong numbers. FORCE=1 runs anyway. CASE=text runs only the cases with the text.
set -euo pipefail
cd "$(dirname "$0")/.."
rounds=${1:-7}
results=${2:-}
benches=${BENCHES:-dispatcher ring lvc symbols}
cpp=${NODENATIVE:-../nodenative}
cxx=${CXX:-c++}
openssl=${OPENSSL_ROOT_DIR:-$(brew --prefix openssl 2>/dev/null || echo /usr)}
includes=(-I"$cpp/include" -I"$cpp/deps/quill/include" -I"$cpp/deps/libuv/include" -I"$cpp/deps/llhttp/include"
  -isystem "$openssl/include" -isystem "$cpp/deps/re2" -isystem "$cpp/deps/abseil-cpp"
  -isystem "$cpp/deps/rapidjson/include" -I"$cpp/src")
defines=(-DNDEBUG -DQUILL_DISABLE_NON_PREFIXED_MACROS -DNNATIVE_USE_RE2=1)

# The C++ sources and the Rust package of each
sources() {
  case $1 in
  dispatcher) echo "$cpp/src/engine/Dispatcher.cpp $cpp/src/engine/Record.cpp" ;;
  ring) echo "$cpp/src/util/Disruptor.cpp $cpp/src/util/Endpoints.cpp $cpp/src/util/SpscRing.cpp" ;;
  lvc) echo "$cpp/src/util/LastValueCache.cpp $cpp/src/util/Endpoints.cpp $cpp/src/util/SpscRing.cpp" ;;
  lvc_cycle) echo "$cpp/src/util/LastValueCache.cpp $cpp/src/util/LvcCycleCache.cpp $cpp/src/util/Endpoints.cpp \
    $cpp/src/util/SpscRing.cpp" ;;
  lvc_local) echo "$cpp/src/util/LastValueCache.cpp $cpp/src/util/LvcCycleCache.cpp $cpp/src/util/Disruptor.cpp \
    $cpp/src/util/Endpoints.cpp $cpp/src/util/SpscRing.cpp" ;;
  # The log, RecordText and NanoTime: Symbol.cpp logs a key with other values for filled fields (warnKept)
  symbols | shm) echo "$cpp/src/engine/Symbol.cpp $cpp/src/engine/Record.cpp $cpp/src/engine/SharedMemory.cpp \
    $cpp/src/util/MappedFile.cpp $cpp/src/log.cpp $cpp/src/engine/RecordText.cpp $cpp/src/util/NanoTime.cpp" ;;
  latency) echo "$cpp/src/util/LatencyReporter.cpp $cpp/src/util/CpuTicks.cpp $cpp/src/util/NanoTime.cpp" ;;
  uri_template) echo "$cpp/src/UriTemplate.cpp $cpp/src/UriTemplateFormat.cpp $cpp/src/UriTemplateValue.cpp \
    $cpp/src/Regex.cpp" ;;
  # KdbIpc.hpp is internal: kdb_ipc.cpp includes it from src
  kdb_ipc) echo "$cpp/src/engine/KdbIpc.cpp" ;;
  *) echo "unknown benchmark $1" >&2 && exit 2 ;;
  esac
}
# The libraries of the C++ build (out/cmake, of nodenative's default preset) that a bench links: RE2 and its abseil
libs() {
  case $1 in
  uri_template)
    echo "$cpp/out/cmake/deps/re2/libre2.a $(find "$cpp/out/cmake/deps/abseil-cpp" -name '*.a' | sort)"
    # abseil reads the time zone of macOS
    [ "$(uname)" = Darwin ] && echo "-framework CoreFoundation"
    ;;
  esac
}
package() {
  case $1 in
  dispatcher) echo nodenative ;;
  ring | lvc | lvc_cycle | lvc_local) echo nodenative-channel ;;
  symbols | latency) echo nodenative-core ;;
  shm) echo nodenative-shm ;;
  uri_template) echo nodenative-http ;;
  kdb_ipc) echo nodenative-kdb ;;
  esac
}

rust() {
  cargo bench -q -p "$1" --bench "$2" --no-run --message-format=json "${@:3}" 2>/dev/null |
    sed -n 's/.*"executable":"\([^"]*\)".*/\1/p' | tail -1
}

echo "building" >&2
for bench in $benches; do
  out=target/compare/$bench
  mkdir -p "$out"
  read -r -a files <<<"$(sources "$bench")"
  read -r -d '' -a libraries < <(libs "$bench") || true
  # As nodenative's CMake builds it by default (RelWithDebInfo), and with everything that makes C++ faster
  "$cxx" -std=c++23 -O2 -g "${defines[@]}" "${includes[@]}" "bench/cpp/$bench.cpp" "${files[@]}" ${libraries[@]+"${libraries[@]}"} -o "$out/cpp"
  "$cxx" -std=c++23 -O3 -flto "${defines[@]}" "${includes[@]}" "bench/cpp/$bench.cpp" "${files[@]}" ${libraries[@]+"${libraries[@]}"} \
    -o "$out/cpp-lto"
  # As cargo builds a release by default, and with the profile of this workspace: fat LTO, one codegen unit
  cp "$(CARGO_TARGET_DIR=target/compare/default rust "$(package "$bench")" "$bench" \
    --config 'profile.bench.lto=false' --config 'profile.bench.codegen-units=16')" "$out/rust"
  cp "$(rust "$(package "$bench")" "$bench")" "$out/rust-lto"
done

load=$(uptime | sed 's/.*load average[s]*: *//; s/[ ,].*//')
if [ -z "${FORCE:-}" ] && awk "BEGIN { exit !($load > 3) }"; then
  echo "the machine is busy (load $load): the numbers would be wrong. FORCE=1 runs anyway." >&2
  exit 1
fi

raw=$(mktemp)
trap 'rm -f "$raw"' EXIT
programs=(cpp cpp-lto rust rust-lto)
for ((round = 1; round <= rounds; round++)); do
  echo "round $round of $rounds" >&2
  for bench in $benches; do
    for ((i = 0; i < 4; i++)); do
      program=${programs[(i + round) % 4]} # another one is first in each round
      "target/compare/$bench/$program" | sed "s/^/$bench	$program	/" >>"$raw"
    done
  done
done
[ -n "$results" ] && { printf 'bench\tprogram\tcase\tfastest\tmedian\tp99\n'; cat "$raw"; } >"$results"

for bench in $benches; do
  echo
  awk -F'\t' -v bench="$bench" '$1 == bench' "$raw" | cut -f2- | sort -t'	' -k1,1 -k2,2 -k4,4n | awk -F'\t' '
    { key = $1 "\t" $2; n[key]++; value[key, n[key]] = $4 }
    END { for (key in n) print key "\t" value[key, int((n[key] + 1) / 2)] }' |
    awk -F'\t' -v order="$(awk -F'\t' -v bench="$bench" '$1 == bench { print $3 }' "$raw" | awk '!seen[$0]++' |
      tr '\n' '|')" -v bench="$bench" '
    { median[$1, $2] = $3 }
    END {
      count = split(order, cases, "|") - 1
      printf "%-42s %9s %9s %9s %9s\n", bench ", ns, median", "C++", "C++ LTO", "Rust", "Rust LTO"
      for (i = 1; i <= count; i++)
        printf "%-42s %9s %9s %9s %9s\n", cases[i], median["cpp", cases[i]], median["cpp-lto", cases[i]],
          median["rust", cases[i]], median["rust-lto", cases[i]]
    }'
done
