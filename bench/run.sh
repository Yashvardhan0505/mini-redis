#!/usr/bin/env bash
# Benchmarks mini-redis against real Redis 7.4.0 with redis-benchmark, on the
# same machine and all over loopback, then takes CPU profiles of mini-redis
# under the same load. Needs Linux, Go and Docker; CI runs it (bench.yml).
#
#   BASE=main bash bench/run.sh [output-dir]
#
# With BASE (a git commit), that version of mini-redis is benchmarked in the
# same run as a "before". Numbers from different runs are not comparable:
# CI machines differ by 30% and more from run to run.
#
# Writes CSVs for each server, summary.md (a table) and cpu-P1.pprof /
# cpu-P16.pprof (open one with: go tool pprof -http=: mini-redis cpu-P16.pprof).
set -euo pipefail
out=${1:-bench-out}
mkdir -p "$out"
image=redis:7.4.0
tests=set,get,incr,lpush,lpop,lrange_100
requests=200000
clients=50
pids=()
trap 'kill "${pids[@]}" 2>/dev/null; docker rm -f bench-redis >/dev/null 2>&1' EXIT

go build -o "$out/mini-redis" ./cmd/mini-redis
"$out/mini-redis" -addr 127.0.0.1:6380 -pprof 127.0.0.1:6060 2>"$out/mini-redis.log" &
pids+=($!)
if [ -n "${BASE:-}" ]; then
  git worktree add -q --detach "$out/base-src" "$BASE"
  (cd "$out/base-src" && go build -o ../mini-redis-base ./cmd/mini-redis)
  git worktree remove --force "$out/base-src"
  "$out/mini-redis-base" -addr 127.0.0.1:6381 2>/dev/null &
  pids+=($!)
fi
# --network host: no Docker port proxy in the way, so every server is on
# plain loopback. Persistence off: this measures the command path.
docker run -d --name bench-redis --network host $image \
  redis-server --port 6379 --save '' --appendonly no >/dev/null
sleep 2

bench() { # port, then extra redis-benchmark flags
  docker run --rm --network host $image redis-benchmark -h 127.0.0.1 -p "$1" \
    -q --csv -t $tests -n $requests -c $clients "${@:2}" 2>/dev/null
}

# -P 1: one command per round trip, like most apps. -P 16: pipelined, which
# shows the cost of the server's own code more than the network's.
for p in 1 16; do
  bench 6379 -P $p >"$out/redis-P$p.csv"
  if [ -n "${BASE:-}" ]; then bench 6381 -P $p >"$out/base-P$p.csv"; fi
  bench 6380 -P $p >"$out/mini-P$p.csv"
done

# Profile mini-redis for 15 s under each load.
for p in 1 16; do
  curl -s -o "$out/cpu-P$p.pprof" "http://127.0.0.1:6060/debug/pprof/profile?seconds=15" &
  prof=$!
  while kill -0 $prof 2>/dev/null; do bench 6380 -P $p >/dev/null || true; done
  go tool pprof -top -nodecount=30 "$out/mini-redis" "$out/cpu-P$p.pprof" >"$out/profile-P$p.txt" 2>/dev/null
done

python3 - "$out" "${BASE:-}" <<'EOF'
import csv, sys, os
out, base = sys.argv[1], sys.argv[2]
def load(name):
    path = os.path.join(out, name)
    if not os.path.exists(path):
        return None
    with open(path) as f:
        return {row["test"]: float(row["rps"]) for row in csv.DictReader(f)}
head = "| Test | Redis 7.4.0 | mini-redis | mini-redis / Redis |"
rule = "|---|---:|---:|---:|"
if base:
    head = f"| Test | Redis 7.4.0 | mini-redis before ({base}) | mini-redis now | now / Redis | now / before |"
    rule = "|---|---:|---:|---:|---:|---:|"
lines = [head, rule]
for p in (1, 16):
    redis, mini, before = load(f"redis-P{p}.csv"), load(f"mini-P{p}.csv"), load(f"base-P{p}.csv")
    for test, r in redis.items():
        if test.startswith("LPUSH (needed"):
            continue  # setup for LRANGE, same as LPUSH
        m = mini.get(test, 0)
        row = f"| {test.split(' (')[0]}, pipeline {p} | {r:,.0f} |"
        if before:
            b = before.get(test, 0)
            row += f" {b:,.0f} | {m:,.0f} | {m / r:.0%} | {(m / b - 1) if b else float('nan'):+.0%} |"
        else:
            row += f" {m:,.0f} | {m / r:.0%} |"
        lines.append(row)
lines.append("")
lines.append(f"Requests per second. {os.cpu_count()} CPUs, 50 clients, 200,000 requests per test, all in one run.")
open(os.path.join(out, "summary.md"), "w").write("\n".join(lines) + "\n")
EOF
cat "$out/summary.md"
for p in 1 16; do echo; echo "CPU profile, pipeline $p:"; head -40 "$out/profile-P$p.txt"; done
