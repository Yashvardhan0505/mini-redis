# Mini Redis — Design Note

A small Redis-compatible key-value server in Go. The real `redis-cli` and real
Redis client libraries must work against it unchanged.

## Goals

- Speak RESP2, Redis's wire protocol, so existing tools connect.
- Handle many clients at once, safely (no data races).
- Match real Redis replies, including error messages, for every supported command.
- Survive a crash without losing acknowledged writes (when `appendfsync always`).
- Prove all of the above with tests, a compatibility fuzzer and benchmarks.

## Architecture

```
client ──TCP──> server ──bytes──> resp (parse) ──command──> commands ──> store
                  ^                                             │           │
                  └────────── resp (encode reply) <─────────────┘          aof (append-only log)
```

| Package | Job | Knows about |
|---|---|---|
| `internal/resp` | Parse and encode RESP. Handles partial reads, pipelining, bad input. | Bytes only. No networking. |
| `internal/server` | Accept TCP connections; one goroutine per client; read, dispatch, write. | `resp`, `commands` |
| `internal/commands` | Command table: name → handler. Argument checks and Redis-exact errors. | `store` |
| `internal/store` | The keyspace: values, types, expiry. One `sync.Mutex` to start. | A `Clock` interface |
| `internal/aof` | Append each write command; replay on startup; rewrite to compact. | `resp` |
| `cmd/mini-redis` | `main`: flags, wiring, start the server. | everything |

Key decisions:

- **Goroutine per connection + one global lock.** Simplest correct model, and Go's
  scheduler handles thousands of connections. Redis itself is single-threaded, so
  one lock is a fair starting point. A plain `Mutex`, not an `RWMutex`: lazy expiry
  deletes keys during `GET`, so reads also write. Revisit only if the profiler in
  step 9 says so.
- **Parser separate from networking.** Lets it be unit- and fuzz-tested on byte slices.
- **Injectable clock.** Expiry tests advance a fake clock instead of sleeping.
- **AOF, not RDB snapshots.** Simpler to make crash-safe; replay is just "run the
  commands again".

## Commands supported

| Group | Commands | Step |
|---|---|---|
| Connection | `PING`, `ECHO` | 2 |
| Strings | Plain `GET`, `SET` (needed to test the shared store) | 3 |
| Strings | `SET` options (`EX`, `PX`, `NX`, `XX`), `DEL`, `EXISTS`, `INCR`, `KEYS` | 4 |
| Expiry | `EXPIRE`, `PEXPIRE` (with `NX`, `XX`, `GT`, `LT`), `TTL`, `PTTL` | 5 |
| One extra type | Lists (`LPUSH`, `RPOP`, `LRANGE`) or hashes (`HSET`, `HGET`) — decide at step 7 | 7 |

`SET`'s other options (`GET`, `EXAT`, `PXAT`, `KEEPTTL`) are out of scope and get
`ERR syntax error`.

Expiry works like Redis. A key is removed when someone touches it after its time
(lazy). Also, 10 times a second a background cycle samples 20 keys that have an
expiry, deletes the expired ones, and repeats while more than 10% of a sample was
expired, using at most 25% of the interval. A separate index of keys with an
expiry keeps sampling cheap, and it is rebuilt once it falls under a quarter of
its peak size: Go maps never shrink, and sampling a map that once held a million
keys took 2.7 ms per sample with every client waiting. Each store call reads the
clock once, like Redis's one time snapshot per command, and tests swap in a
fake clock to move time forward instantly.

Unknown commands return Redis's exact error: `ERR unknown command '<name>', with args beginning with: ...`

## Out of scope (on purpose)

Clustering, replication, pub/sub, Lua scripting, transactions (`MULTI`), RESP3,
ACLs/auth, RDB snapshots. Each would add weeks without showing a new core skill.

## How it is proven

| Claim | Evidence |
|---|---|
| Parser never crashes | Go native fuzz test (`go test -fuzz`) |
| Concurrency is safe | 1,000-client test under `go test -race` in CI |
| Behaves like Redis | Differential test: 10,000 random commands vs. real Redis, zero mismatches |
| Durable | `kill -9` mid-write test, restart, no acknowledged data lost |
| Fast enough | `redis-benchmark` vs. real Redis, before/after profiling, numbers in README |

## Tooling

- Formatter: `gofmt`. Linters: `go vet` and `staticcheck`.
- CI (GitHub Actions, every push): format check, vet, staticcheck, `go test -race`.
