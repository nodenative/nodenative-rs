#!/usr/bin/env bash
# The CPU time of an HttpServer for a request: user and system, in µs, of the Rust server (the example `serve`) and of
# the C++ sample engine in turns, with the same config: a StaticFile, and GET of its file of 1 KiB, one request at a
# time on one connection (bench/http_client.py). Also the allocations of a request of the Rust server.
#
#   bench/http_cpu.sh [rounds] [requests]       # 3 rounds of 100000 requests
#
# NODENATIVE=folder of the C++ sources and build (../nodenative); SERVE=another build of the example. Prints: server, round, client round trip, user,
# system, allocations; ps counts in hundredths of a second.
set -euo pipefail
rounds=${1:-3}
requests=${2:-100000}
here=$(cd "$(dirname "$0")" && pwd)
cpp=${NODENATIVE:-$here/../../nodenative}/out/cmake/engine_sample
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT

serve=${SERVE:-$here/../target/release/examples/serve}
[ -n "${SERVE:-}" ] || cargo build -q --release -p nodenative-http --example serve
mkdir "$work/files"
printf '<html>app</html>' > "$work/files/index.html"
head -c 1024 /dev/zero | tr '\0' x > "$work/files/app.js"
for port in 18181 18182; do
  cat > "$work/$port.yaml" <<YAML
nodes:
  - name: web
    type: HttpServer
    params:
      threads: 1
      listeners: [{ http: 127.0.0.1:$port }]
      plugins: [{ type: StaticFile, root: $work/files, cache: 1h }]
YAML
done

# User and system time of a process, in hundredths of a second
times() {
  ps -o utime=,stime= -p "$1" | awk '{split($1,u,"[:.]"); split($2,s,"[:.]");
    print (u[1]*60+u[2])*100+u[3], (s[1]*60+s[2])*100+s[3]}'
}

echo "# load before: $(sysctl -n vm.loadavg) at $(date '+%H:%M')"
printf 'server\tround\tround_trip\tuser\tsystem\tallocations\n'
for round in $(seq "$rounds"); do
  for server in rust cpp; do
    if [ "$server" = rust ]; then
      port=18181
      "$serve" "$work/$port.yaml" "$work/allocations" >/dev/null 2>&1 &
    else
      port=18182
      "$cpp" -c "$work/$port.yaml" -i web >/dev/null 2>&1 &
    fi
    pid=$!
    sleep 1.5
    python3 "$here/http_client.py" $port 2000 >/dev/null
    sleep 0.3
    read -r user0 system0 <<<"$(times $pid)"
    allocations0=$(cat "$work/allocations" 2>/dev/null || echo 0)
    trip=$(python3 "$here/http_client.py" $port "$requests")
    sleep 0.3
    read -r user1 system1 <<<"$(times $pid)"
    allocations1=$(cat "$work/allocations" 2>/dev/null || echo 0)
    kill $pid
    wait $pid 2>/dev/null || true
    per() { awk -v n="$1" -v r="$requests" 'BEGIN { printf "%.1f", n / r }'; }
    allocations=$([ $server = rust ] && per $(( (allocations1 - allocations0) * 1 )) || echo "")
    printf '%s\t%s\t%s\t%s\t%s\t%s\n' $server "$round" "$trip" "$(per $(( (user1 - user0) * 10000 )))" \
      "$(per $(( (system1 - system0) * 10000 )))" "$allocations"
  done
done
echo "# load after: $(sysctl -n vm.loadavg) at $(date '+%H:%M')"
