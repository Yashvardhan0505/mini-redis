#!/usr/bin/env bash
# Experiment (not run in CI): mini-redis throughput with GOMAXPROCS 1, 2 and 4
# on the same machine as redis-benchmark. Needs Linux, Go and Docker.
set -euo pipefail
go build -o /tmp/mini-redis ./cmd/mini-redis
for n in 1 2 4; do
  GOMAXPROCS=$n /tmp/mini-redis -addr 127.0.0.1:6381 2>/dev/null &
  pid=$!
  sleep 1
  for p in 1 16; do
    echo "GOMAXPROCS=$n pipeline $p:"
    docker run --rm --network host redis:7.4.0 redis-benchmark -h 127.0.0.1 -p 6381 \
      -q -t set,get,incr -n 200000 -c 50 -P $p 2>/dev/null
  done
  kill $pid; wait $pid 2>/dev/null || true
done
