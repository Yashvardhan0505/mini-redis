# Mini Redis

[![CI](https://github.com/Yashvardhan0505/mini-redis/actions/workflows/ci.yml/badge.svg)](https://github.com/Yashvardhan0505/mini-redis/actions/workflows/ci.yml)

A Redis-compatible key-value server written from scratch in Go. It speaks Redis's
wire protocol (RESP2), so the real `redis-cli` and real Redis client libraries
work against it unchanged. Every reply is checked byte for byte against
real Redis 7.4 in CI, with its append-only file on it survives `kill -9` without losing
acknowledged writes, and it does 75–89% of Redis's throughput.

![The real redis-cli talking to mini-redis: strings with expiry, a counter, a list used as a queue, a WRONGTYPE error, then a restart that brings the data back from the append-only file](docs/demo.gif)

## Quick start

With Docker (nothing else needed):

```sh
git clone https://github.com/Yashvardhan0505/mini-redis.git
cd mini-redis
docker compose up -d          # builds and starts it on localhost:6379, data kept in a volume
docker compose run --rm cli   # redis-cli connected to it; try: SET hello world, then GET hello
docker compose down -v        # stop it and delete the data
```

CI checks the promise on every push: from a fresh clone to a server that
answers `PING` in under 2 minutes, with nothing cached. The same steps were
tried by hand on Windows 11 with Docker Desktop (about 2 minutes the first
time). If port 6379 is
taken (by a real Redis, say), change `127.0.0.1:6379:6379` in
`compose.yaml` to `127.0.0.1:6380:6379` and connect on port 6380.

With Go 1.27 or newer:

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

```mermaid
flowchart TB
    subgraph S["server: one goroutine per client"]
        P["resp.ParseCommand"] -->|args| X["commands.Execute"]
        X -->|reply| R["resp.Append..."]
    end
    C["redis-cli or a client library"] -->|"TCP, RESP2"| P
    X -->|"one mutex"| ST[("store: strings, lists, expiry times")]
    E["active expiry, 10 times a second"] -->|"samples, deletes"| ST
    ST -->|"every change, in order"| A["aof: append-only file"]
    A -.->|"replayed on start"| ST
    R -->|"after the AOF is written"| C
```

A command is parsed, run against the store under one lock, logged to the
append-only file (when `-aof` is on; Docker turns it on), and only then
answered, so a client never sees "OK" for a
write that a crash could lose (with `-appendfsync always`, not even a power
cut).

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

## Performance

[`bench/run.sh`](bench/run.sh) runs `redis-benchmark` against Redis 7.4.0
and mini-redis on the same machine, over loopback, then profiles mini-redis
under the same load. [CI](.github/workflows/bench.yml) runs it on every push,
and on a branch it also builds `main` and measures it in the same run as the
"before".

Thousands of requests per second with 16 commands pipelined (where the
server's own code matters most). Tall bar: Redis 7.4.0. Short bar:
mini-redis. Line: mini-redis before the optimization.

```mermaid
xychart-beta
    title "Pipeline 16, thousands of requests/s (4 CPUs, 50 clients)"
    x-axis [SET, GET, INCR, LPUSH, LPOP, "LRANGE 100"]
    y-axis "k req/s" 0 --> 1100
    bar [971, 1005, 1020, 943, 870, 147]
    bar [772, 800, 769, 707, 775, 119]
    line [760, 791, 741, 752, 772, 120]
```

| Test | Redis 7.4.0 | mini-redis before | mini-redis after | after / Redis |
|---|---:|---:|---:|---:|
| SET, pipeline 1 | 65,854 | 53,333 | 52,715 | 80% |
| GET, pipeline 1 | 64,746 | 52,924 | 53,533 | 83% |
| INCR, pipeline 1 | 65,789 | 53,319 | 53,036 | 81% |
| LPUSH, pipeline 1 | 64,185 | 53,064 | 53,262 | 83% |
| LPOP, pipeline 1 | 66,890 | 52,798 | 52,966 | 79% |
| LRANGE_100, pipeline 1 | 48,158 | 38,625 | 38,008 | 79% |
| SET, pipeline 16 | 970,874 | 760,456 | 772,201 | 80% |
| GET, pipeline 16 | 1,005,025 | 790,514 | 800,000 | 80% |
| INCR, pipeline 16 | 1,020,408 | 740,741 | 769,231 | 75% |
| LPUSH, pipeline 16 | 943,396 | 751,880 | 706,714 | 75% |
| LPOP, pipeline 16 | 869,565 | 772,201 | 775,194 | 89% |
| LRANGE_100, pipeline 16 | 146,520 | 119,546 | 119,261 | 81% |

Requests per second, one CI run (GitHub `ubuntu-latest`, 4 CPUs), 50
clients, 200,000 requests per test, all three servers measured in the same
run. **mini-redis does 75–89% of Redis's throughput.**

**What the profile showed.** With one command per round trip, about 75% of
mini-redis's CPU time is in the kernel (`write` 47%, `read` 20%) and about
20% in Go's scheduler waking goroutines; mini-redis's own code is under 7%.
With 16 commands pipelined, the biggest piece of its own code was the
protocol parser (14% of CPU): finding each line's end with `bytes.Index`
and converting every length with `strconv.ParseInt`. Two small leaks also
showed up: log entries were built for every write even with no AOF, and
every command name was copied to lowercase it.

**What changed.** The parser now finds line ends with `bytes.IndexByte` and
reads numbers in one pass (fuzz-tested against the old version). Log
entries are only built when an AOF is on, and command names are lowercased
in a stack buffer. The parser's share of CPU fell from 14% to 11%, and the
Go benchmark for parsing 100 pipelined commands got 25–30% faster.

**What it did to throughput: almost nothing, and that is the finding.**
Before and after are within 2% of each other at pipeline 1 and within a
few percent at pipeline 16, which is the noise of these machines. The
parser was the biggest cost in mini-redis's own code, but its own code is
a small part of the total: the time goes to system calls and the Go
scheduler. A first run that measured "before" last showed a +20% "gain";
measuring "before" first made it vanish, so each server is measured in the
same run and the numbers are only compared within one run.

**What does help: one CPU for Go.** In repeated runs, in both orders,
mini-redis with `GOMAXPROCS=1` was 10–25% faster than with all 4 CPUs
(pipeline 16: 0.92–1.07M vs. 0.77–0.80M requests/s). With one global lock,
extra threads probably mostly spin, wake each other and fight over the lock, which
is also why Redis runs commands on one thread. This was measured with
`redis-benchmark` sharing the same 4 CPUs, so it is not made the default;
set `GOMAXPROCS=1` if your clients run on the same machine
([`bench/procs.sh`](bench/procs.sh) repeats the experiment).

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
- [x] Benchmarks against real Redis with `redis-benchmark`, profiling and optimization
- [x] One-command run with Docker, demo, write-up: [Building a Redis clone in Go: four things that surprised me](https://dev.to/yashvardhan0505/building-a-redis-clone-in-go-four-things-that-surprised-me-11h6) (on DEV; [copy in this repo](docs/blog.md))

## Author

Built by **Yashvardhan Singh** ([@Yashvardhan0505](https://github.com/Yashvardhan0505)).
