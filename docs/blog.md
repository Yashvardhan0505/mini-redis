# Building a Redis clone in Go: four things that surprised me

I built [mini-redis](https://github.com/Yashvardhan0505/mini-redis), a
Redis-compatible server written from scratch in Go. It speaks Redis's wire
protocol, so the real `redis-cli` and client libraries work against it
unchanged. It has strings, lists, expiry and an append-only file, 21
commands in all.

The code was the easy part. What taught me the most was proving that the
code was right. Here are four things that surprised me.

## 1. "Looks like Redis" is not a test. Real Redis is.

My unit tests checked the replies I *expected* Redis to give. But what I
expected and what Redis actually does are two different things.

So I wrote a differential test. It sends the same 100,000 random commands
to mini-redis and to a real Redis 7.4, then compares every reply byte for
byte. The commands are deliberately nasty: 64-bit limits, numbers Redis
rejects (`01`, ` 1`, `1.5`), binary data, mixed-case names, wrong argument
counts, and keys that change type between commands. CI runs it on every
push, with a new random seed each time.

It found a real difference. For `LPOP key count`, Redis reports a count that
isn't a number with the same message it uses for a negative count. No unit
test of mine would have caught that, because I had written the test from my
own assumption.

The harness itself had a bug that scared me more. The first draft passed
random arguments such as `x` as keys. Run against someone's real Redis, it
could have deleted their data. I caught it by pointing the test at a
*second copy of mini-redis* and checking which keys were left at the end.
Now every key carries a prefix unique to the run, and the test deletes them
when it finishes.

## 2. Persistence bugs hide in time

The append-only file (AOF) logs every change. On restart, the server
replays it. That sounds simple until you add expiry.

If you log `EXPIRE key 60` as it was typed, replaying it tomorrow gives the
key another 60 seconds it should never have had. So mini-redis logs the
*effect* instead of the command: `SET key value PXAT <absolute time>` and
`PEXPIREAT`. A replay then gives the same keys, however much time has passed.

That fixed one bug and exposed another. Picture a key whose first expiry
had passed by the time of the restart, but which a later `PEXPIREAT` had
extended. During replay, the key looked expired at the first line and was gone before the second line
could save it. Redis solves this by pausing expiry while it loads, so I did
the same: during replay, the clock reads zero.

Then lists found a third one. A list expires, and later an `LPUSH` creates
a new list under the same key. With expiry paused, the replay still had the
old list and pushed onto it. The fix: when a key expires, log a `DEL`, just
as Redis does.

None of these showed up in normal use. They only appeared because a test
kills the real binary with `kill -9` while 16 clients are writing, restarts
it, and checks that every write that got an "OK" is still there.

## 3. I fixed the biggest hotspot, and nothing got faster

I benchmarked mini-redis against Redis 7.4 with `redis-benchmark`, then
profiled it. With 16 commands pipelined, the biggest piece of my own code
was the protocol parser, at 14% of CPU. I rewrote the hot parts: a single
byte search to find line ends, and a one-pass number parser that a fuzz
test checks against the old version.

The parser's share of CPU fell to 11%, and a microbenchmark got 25–30%
faster. Throughput didn't change.

The profile had already told me why, and I hadn't listened. With one
command per round trip, about 75% of the CPU time is in the kernel, reading
and writing sockets, and about 20% is in Go's scheduler waking goroutines.
My own code is under 7%. Making a small part faster barely moves the total.

The lesson that stung: my first before-and-after run showed a 20% "gain".
I had always benchmarked the old version last. When I measured it first,
the gain vanished. Cloud CI machines vary by 30% or more from run to run,
and even within a run. Now the benchmark builds the old version and
measures it in the same run as the new one, and I only compare numbers
from one run.

What did help was something I didn't expect: running Go on one CPU.
mini-redis keeps all data behind one lock. With 4 CPUs, extra threads
probably mostly spin, wake each other and fight over that lock (the
profile showed the scheduler busy; I didn't measure the lock on its own). With
`GOMAXPROCS=1` it was 10–25% faster in repeated runs, in both orders. That
is also, roughly, why Redis runs commands on a single thread.

Final numbers: mini-redis does 75–89% of Redis's throughput.

## 4. Saying no is part of the design

mini-redis has no clustering, replication, pub/sub, Lua scripting or
transactions. Each would take weeks and teach me nothing new about the core
problems: parsing, concurrency, durability and compatibility. I wrote these
choices down in the README and the design note. I think deciding what *not*
to build, and saying why, is as much a part of engineering as the code.

## Try it

```sh
git clone https://github.com/Yashvardhan0505/mini-redis.git
cd mini-redis
docker compose up -d && docker compose run --rm cli
```

The [README](https://github.com/Yashvardhan0505/mini-redis#readme) has the benchmarks, and the
[design note](https://github.com/Yashvardhan0505/mini-redis/blob/main/docs/DESIGN.md) has the reasoning behind each choice.
