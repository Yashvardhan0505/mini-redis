# Mini Redis

[![CI](https://github.com/Yashvardhan0505/mini-redis/actions/workflows/ci.yml/badge.svg)](https://github.com/Yashvardhan0505/mini-redis/actions/workflows/ci.yml)

A Redis-compatible key-value server written from scratch in Go. It speaks Redis's
wire protocol (RESP2), so the real `redis-cli` and real Redis client libraries
work against it unchanged.

```text
$ redis-cli SET greeting hello EX 60
OK
$ redis-cli GET greeting
"hello"
$ redis-cli INCR visits
(integer) 1
$ redis-cli KEYS 'g*'
1) "greeting"
```

## Quick start

Requires Go 1.27 or newer.

```sh
git clone https://github.com/Yashvardhan0505/mini-redis.git
cd mini-redis
go run ./cmd/mini-redis                       # listens on 127.0.0.1:6379 (this machine only)
go run ./cmd/mini-redis -addr 127.0.0.1:6380  # or pick another port
go run ./cmd/mini-redis -aof appendonly.aof   # save every change, reload it on restart
go run ./cmd/mini-redis -aof appendonly.aof -appendfsync always  # fsync before every reply
```

Then connect with `redis-cli` (or any Redis client) and use the commands below.

It accepts only local connections by default, because there is no password.
`-addr :6379` opens it to the network; only do that on a network you trust.

Run the tests:

```sh
go test ./...                          # all tests
go test -race ./...                    # with Go's race detector (needs a C compiler on Windows)
go test -run='^$' -fuzz=FuzzParseCommand ./internal/resp   # fuzz the protocol parser
MINI_REDIS_DIFF_ADDR=127.0.0.1:6379 go test -run MatchesRealRedis ./internal/server  # compare with a real Redis
```

The last line compares replies with a real Redis (7.4 matches exactly). In
PowerShell on Windows, set the variable first:

```powershell
$env:MINI_REDIS_DIFF_ADDR = "127.0.0.1:6379"; go test -run MatchesRealRedis ./internal/server
```

## Supported commands

| Command | Notes |
|---|---|
| `PING [message]` | |
| `ECHO message` | |
| `GET key` | |
| `SET key value [NX\|XX] [EX seconds\|PX ms\|EXAT unix-s\|PXAT unix-ms]` | `NX`/`XX` set only if the key is missing/present |
| `DEL key [key ...]` | Returns how many keys were deleted |
| `EXISTS key [key ...]` | A key named twice counts twice, like Redis |
| `INCR key` | Atomic, even with many clients at once |
| `KEYS pattern` | Redis glob syntax: `*`, `?`, `[abc]`, `[^a]`, `[a-z]`, `\x` |
| `EXPIRE key seconds [NX\|XX\|GT\|LT]` | Also `PEXPIRE` in milliseconds, and `EXPIREAT`/`PEXPIREAT` with a Unix time. A time in the past deletes the key |
| `TTL key` | Seconds left; `-1` = no expiry, `-2` = no such key. Also `PTTL` in milliseconds |
| `TYPE key` | `string`, `list` or `none` |
| `LPUSH key element [element ...]` | Also `RPUSH` at the tail. Returns the new length |
| `LPOP key [count]` | Also `RPOP` from the tail. An emptied list is deleted |
| `LRANGE key start stop` | Negative indexes count from the end: `LRANGE key 0 -1` is the whole list |
| `LLEN key` | |

Using a command on the wrong type of key (`GET` on a list, `LPUSH` on a
string) gets Redis's `WRONGTYPE Operation against a key holding the wrong kind
of value`. Error messages match real Redis word for word, for example
`ERR wrong number of arguments for 'get' command` and
`ERR value is not an integer or out of range`.

## How it works

```text
client ──TCP──> server ──bytes──> resp.ParseCommand ──args──> commands ──> store
                  ^                                              │
                  └──────────── resp.Append* (reply) <───────────┘
```

| Package | Job |
|---|---|
| [`internal/resp`](internal/resp) | Parses commands and encodes replies. Bytes in, bytes out, no networking. |
| [`internal/server`](internal/server) | Accepts TCP connections, one goroutine per client. |
| [`internal/commands`](internal/commands) | The command table, argument checks and Redis-exact errors. |
| [`internal/store`](internal/store) | The keyspace (strings and lists) shared by all clients, guarded by one mutex. |
| [`internal/aof`](internal/aof) | The append-only file: logs every change, replays it on start, compacts it. |
| [`cmd/mini-redis`](cmd/mini-redis) | `main`: flags and wiring. |

The full reasoning is in [docs/DESIGN.md](docs/DESIGN.md).

## Design decisions

- **One goroutine per client, one lock for the keyspace.** Simple and provably
  safe, and close to how Redis itself works (single-threaded). Each store method
  is atomic; `INCR` reads and writes inside one locked call, so concurrent
  increments are never lost.
- **The parser is separate from networking.** It works on byte slices, so it is
  unit-tested and fuzz-tested without sockets. It handles partial reads,
  pipelined commands and malformed input.
- **Never trust the client.** A client that claims "1 billion arguments" does not
  make the server reserve memory; one unfinished command is capped at 1 GB, like
  Redis's `client-query-buffer-limit`; replies are sent every 64 KB, so many
  pipelined reads of a big value can't pile up in memory; error text is stripped
  of line breaks so a client cannot inject fake replies. The server listens on
  localhost only unless told otherwise.
- **Expiry like Redis.** Expired keys are removed when touched, and a background
  cycle samples keys with an expiry 10 times a second, so keys nobody reads
  again don't fill memory. The clock can be swapped in tests, so expiry tests
  run instantly instead of sleeping.
- **Persistence like Redis's AOF.** With `-aof`, every change is appended to a
  file as a Redis command and replayed on start. Changes are logged by their
  effect with absolute times (`SET k v PXAT ...`), so a restart days later
  rebuilds exactly the same keys. The file is written before any reply is
  sent, so killing the process never loses an acknowledged write; with
  `-appendfsync always` it is also fsynced first, and clients replying at the
  same moment share one fsync. A command cut off by a crash is dropped on
  load. When the file doubles (from 64 MB) it is rewritten to one `SET` per
  key while clients keep running.
- **Lists as a double-ended queue.** Each list is two Go slices, one growing
  from each end, so pushing or popping at either end and reading any index
  are O(1).
- **Exact compatibility over convenience.** `KEYS` uses a line-by-line port of
  Redis's own pattern matcher instead of Go's `path.Match`, which treats `/`
  specially. Command names fold ASCII letters only, as Redis does.

## How it is tested

Every push runs these checks in [GitHub Actions](.github/workflows/ci.yml):

| What | How |
|---|---|
| Formatting and lint | `gofmt`, `go vet`, `staticcheck` |
| Unit tests | Exact replies for every command, including error cases and `WRONGTYPE` |
| Lists | The list type checked against a plain slice over 20,000 random pushes and pops at both ends; replay and rewrite of lists |
| Real client library | Integration tests through [go-redis](https://github.com/redis/go-redis) |
| Real `redis-cli` | `redis-cli ping` must return `PONG` |
| Same as real Redis | 100,000 random commands (all of the above, with bad input and wrong types mixed in) go to mini-redis and to a real Redis 7.4, and every reply must be byte-for-byte identical. A new random seed each run |
| Concurrency | 1,000 clients at once under Go's race detector; 1,000 goroutines running `INCR` on one key must reach exactly 10,000; 100 clients sharing a list as a queue must pop every item exactly once |
| Expiry | On a fake clock: exact `TTL` rounding, the expiry boundary, and 10,000 expired keys freed by the background cycle |
| Persistence | The real binary is killed mid-write by 16 clients and restarted: no acknowledged write may be lost. Replay, a cut-off last command, a damaged file, and rewrites while clients write |
| Robustness | Fuzz tests for the protocol parser and the `KEYS` pattern matcher |

## Limitations

These are left out on purpose, to keep the project focused:

- Clustering, replication, pub/sub, Lua scripting, transactions (`MULTI`), RESP3, ACLs.
- `SET` options `GET` and `KEEPTTL`.
- RDB snapshots and the `BGREWRITEAOF` command (the AOF rewrites itself when it grows).
- Inline commands (typing `PING` over plain telnet); `redis-cli` and client libraries don't need them.
- No password or access control, so don't expose it to an untrusted network.

## Roadmap

- [x] RESP parser, TCP server, concurrency, core string commands (version 1)
- [x] Expiry: background cleanup, `EXPIRE` and `TTL`, a test clock
- [x] Persistence: append-only file, crash-safe, with compaction
- [x] One more data type: lists
- [x] Side-by-side compatibility test against real Redis (100,000 random commands in CI)
- [ ] Benchmarks against real Redis with `redis-benchmark`, profiling and optimization

## Author

Built by **Yashvardhan Singh** ([@Yashvardhan0505](https://github.com/Yashvardhan0505)).
