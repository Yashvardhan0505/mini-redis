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
| Absolute times (used by the AOF) | `SET` `EXAT`/`PXAT`, `EXPIREAT`, `PEXPIREAT` | 6 |
| Lists | `LPUSH`, `RPUSH`, `LPOP`, `RPOP` (with count), `LRANGE`, `LLEN`, plus `TYPE` | 7 |

`SET`'s other options (`GET`, `KEEPTTL`) are out of scope and get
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

Persistence (`-aof file`, `-appendfsync always|everysec`) works like Redis's
single-file AOF. The store calls a log hook for every change, under its lock,
so the file gets changes in the exact order they happened. Each change is
logged by its effect with absolute times: `SET k v [PXAT ms]` (also for
`INCR`), `PEXPIREAT k ms`, `DEL k`. Replaying them later gives the same keys
however much time has passed, and keys whose time ran out while the server
was down expire again on load. List commands are logged as they ran
(`LPUSH k a b`, `LPOP k 2`). A key removed because it expired is logged as
`DEL`, like Redis: replay pauses expiry, so without it a later `LPUSH` that
re-created the key would push onto the old list.

The server calls the log's `Flush` before every reply. It hands the new
commands to the operating system, so killing the process never loses an
acknowledged write. Under `always` it also fsyncs, without holding the lock,
and clients that reply meanwhile share the next fsync (group commit). Under
`everysec` a background fsync runs once a second, so a power cut can lose
about a second. It runs under `always` too, for changes no reply flushes,
such as the `DEL`s of keys that expire on an idle server. A failed write or fsync is permanent: the client is
disconnected without its reply, and so is every later one.

On load, a command cut off at the end of the file (a crash mid-write) is
dropped and the file truncated, like `aof-load-truncated yes`; damage
anywhere else stops the server from starting. While loading, expiry is
paused, like Redis: otherwise a key whose first TTL ran out while the server
was down would be gone before the later `PEXPIREAT` that extended it is
replayed.

When the file reaches 64 MB and twice its size after the last rewrite, it is
rewritten to one `SET` per live key. Redis forks to take that snapshot; Go
cannot, so the store's lock is held while the snapshot is built in memory,
and every change after that moment is also copied to a side buffer. The new
file gets the snapshot, then the side buffer, is fsynced, and replaces the
old one (closed first, because Windows cannot replace an open file). A failed
automatic rewrite is tried again only when the file doubles again, since
each try pauses clients.

Each key holds a string or a list. A list is a double-ended queue made of
two slices, `front` (the first items, reversed) and `back`, so pushes and
pops at both ends and any index are O(1), and LRANGE copies only the range.
An emptied list is deleted, and using a command on the wrong type returns
Redis's `WRONGTYPE` error; `SET`, `DEL`, `EXISTS`, `EXPIRE` and `TTL` work on
any type, as in Redis.

Unknown commands return Redis's exact error: `ERR unknown command '<name>', with args beginning with: ...`

## Comparing with real Redis

`internal/server/diff_test.go` sends the same random commands to mini-redis
and to a real Redis and compares the raw replies. CI runs it against Redis
7.4.0 (pinned, the version whose source the code follows) in a service
container, 100,000 commands with a new seed each run (the
seed is printed, and `MINI_REDIS_DIFF_SEED` replays it).

- Commands use eight keys, so keys collide, change type and hit `WRONGTYPE`.
  Arguments mix good values with edge cases: 64-bit limits, numbers Redis
  rejects (`01`, ` 1`, `1.5`), binary data, mixed-case names, wrong
  argument counts and unknown commands.
- Only two differences are allowed, because two correct servers can differ
  there: `KEYS` order, and `TTL`/`PTTL` counting down while the commands
  travel (1 s / 250 ms).
- No key may expire during a run, or it could vanish on one side a moment
  earlier. Durations are 1,000+ seconds or invalid; absolute times are
  decades ahead or long past.
- Every key carries a prefix unique to the run and is deleted at the end,
  so the test is safe against any Redis. An earlier draft passed bare
  arguments such as `x` as keys, which could have deleted someone's key;
  it was caught by comparing mini-redis with a second copy of itself.

It found one difference, now fixed: for `LPOP key count`, Redis reports a
count that is not a number with the same message as a negative one.

## Out of scope (on purpose)

Clustering, replication, pub/sub, Lua scripting, transactions (`MULTI`), RESP3,
ACLs/auth, RDB snapshots. Each would add weeks without showing a new core skill.

## How it is proven

| Claim | Evidence |
|---|---|
| Parser never crashes | Go native fuzz test (`go test -fuzz`) |
| Concurrency is safe | 1,000-client test under `go test -race` in CI |
| Behaves like Redis | Differential test in CI: 100,000 random commands sent to mini-redis and to Redis 7.4, every reply compared byte for byte |
| Durable | `kill -9` mid-write test, restart, no acknowledged data lost |
| Fast enough | `redis-benchmark` vs. Redis 7.4 in CI on every push, with `main` measured in the same run as the "before"; 75–89% of Redis's throughput (README, Performance) |

## Tooling

- Formatter: `gofmt`. Linters: `go vet` and `staticcheck`.
- CI (GitHub Actions, every push): format check, vet, staticcheck, `go test -race`.
- Docker: a static binary in a `scratch` image, run as a non-root user;
  `compose.yaml` publishes it on localhost only and keeps the AOF in a volume.
  A CI job times a cold `docker compose up` to the first `PONG` (must be under
  2 minutes) and checks that data survives a restart.
- Demo: `docs/demo.gif` is recorded in CI by VHS from `docs/demo.tape`, using
  the real `redis-cli`, so it can be re-recorded whenever the output changes.
