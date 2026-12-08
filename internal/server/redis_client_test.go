package server

import (
	"context"
	"errors"
	"fmt"
	"net"
	"reflect"
	"slices"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/Yashvardhan0505/mini-redis/internal/store"
)

// newRedisClient starts a server on db and connects go-redis, a real Redis
// client library, to it. This is step 4's proof that real clients work unchanged.
func newRedisClient(t *testing.T, db *store.Store) *redis.Client {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { ln.Close() })
	go Serve(ln, db, nil)

	c := redis.NewClient(&redis.Options{
		Addr:            ln.Addr().String(),
		Protocol:        2,    // we speak RESP2; HELLO (RESP3) is out of scope
		DisableIdentity: true, // skip CLIENT SETINFO, which we don't implement
		PoolSize:        100,
		PoolTimeout:     30 * time.Second, // the race detector slows CI; default 4s can flake
	})
	t.Cleanup(func() { c.Close() })
	return c
}

func TestWithRedisClient(t *testing.T) {
	var now atomic.Int64 // a fake clock, so expiry needs no sleeping
	now.Store(1_000_000)
	c := newRedisClient(t, store.NewWithClock(now.Load))
	ctx := context.Background()
	check := func(what string, got, want any) {
		t.Helper()
		if !reflect.DeepEqual(got, want) {
			t.Errorf("%s = %v, want %v", what, got, want)
		}
	}

	check("PING", c.Ping(ctx).Val(), "PONG")
	check("ECHO", c.Echo(ctx, "hi").Val(), "hi")

	check("SET", c.Set(ctx, "k", "v", 0).Val(), "OK")
	check("GET", c.Get(ctx, "k").Val(), "v")
	if err := c.Get(ctx, "missing").Err(); !errors.Is(err, redis.Nil) {
		t.Errorf("GET missing: err = %v, want redis.Nil", err)
	}

	check("SETNX existing", c.SetNX(ctx, "k", "x", 0).Val(), false)
	check("SETNX new", c.SetNX(ctx, "fresh", "x", 0).Val(), true)
	check("SET XX missing", c.SetXX(ctx, "missing", "x", 0).Val(), false)
	check("SET XX existing", c.SetXX(ctx, "k", "v2", 0).Val(), true)
	check("GET after XX", c.Get(ctx, "k").Val(), "v2")

	// go-redis sends EX for whole seconds and PX otherwise.
	check("SET EX", c.Set(ctx, "ex", "v", 10*time.Second).Val(), "OK")
	check("SET PX", c.Set(ctx, "px", "v", 1500*time.Millisecond).Val(), "OK")
	check("SET PX short", c.Set(ctx, "short", "v", time.Millisecond).Val(), "OK")
	check("TTL", c.TTL(ctx, "ex").Val(), 10*time.Second)
	check("PTTL", c.PTTL(ctx, "px").Val(), 1500*time.Millisecond)
	now.Add(2)
	if err := c.Get(ctx, "short").Err(); !errors.Is(err, redis.Nil) {
		t.Errorf("GET after expiry: err = %v, want redis.Nil", err)
	}
	check("GET ex", c.Get(ctx, "ex").Val(), "v")

	check("EXPIRE", c.Expire(ctx, "ex", time.Minute).Val(), true)
	check("TTL after EXPIRE", c.TTL(ctx, "ex").Val(), time.Minute)
	check("EXPIRE NX", c.ExpireNX(ctx, "ex", time.Hour).Val(), false)
	check("EXPIRE GT", c.ExpireGT(ctx, "ex", time.Hour).Val(), true)
	check("PEXPIRE", c.PExpire(ctx, "ex", 2500*time.Millisecond).Val(), true)
	check("PTTL after PEXPIRE", c.PTTL(ctx, "ex").Val(), 2500*time.Millisecond)
	check("TTL no expiry", c.TTL(ctx, "fresh").Val(), time.Duration(-1))
	check("TTL missing", c.TTL(ctx, "missing").Val(), time.Duration(-2))

	check("EXISTS", c.Exists(ctx, "k", "k", "missing").Val(), int64(2))
	check("DEL", c.Del(ctx, "k", "missing").Val(), int64(1))
	check("EXISTS after DEL", c.Exists(ctx, "k").Val(), int64(0))

	check("INCR", c.Incr(ctx, "n").Val(), int64(1))
	check("INCR", c.Incr(ctx, "n").Val(), int64(2))
	c.Set(ctx, "word", "abc", 0)
	check("INCR non-number", fmt.Sprint(c.Incr(ctx, "word").Err()), "ERR value is not an integer or out of range")

	c.Set(ctx, "user:1", "a", 0)
	c.Set(ctx, "user:2", "b", 0)
	keys := c.Keys(ctx, "user:*").Val()
	slices.Sort(keys)
	check("KEYS", keys, []string{"user:1", "user:2"})

	check("unknown command", fmt.Sprint(c.Do(ctx, "NOPE", "a").Err()), // Sprint: nil fails cleanly
		"ERR unknown command 'NOPE', with args beginning with: 'a' ")
}

// TestConcurrentIncrNeverLosesCounts: 1,000 goroutines increment one key at
// once. If INCR read and wrote in two separate locked steps, two clients
// could both read 5 and both write 6, and the total would come out short.
func TestConcurrentIncrNeverLosesCounts(t *testing.T) {
	c := newRedisClient(t, store.New())
	ctx := context.Background()
	const workers, each = 1000, 10

	var wg sync.WaitGroup
	for range workers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range each {
				if err := c.Incr(ctx, "counter").Err(); err != nil {
					t.Errorf("INCR: %v", err)
					return
				}
			}
		}()
	}
	wg.Wait()

	if got := c.Get(ctx, "counter").Val(); got != "10000" {
		t.Fatalf("counter = %s, want %d", got, workers*each)
	}
}

func TestListsWithRedisClient(t *testing.T) {
	c := newRedisClient(t, store.New())
	ctx := context.Background()
	if n := c.LPush(ctx, "l", "a", "b").Val(); n != 2 {
		t.Fatalf("LPUSH = %d, want 2", n)
	}
	c.RPush(ctx, "l", "c")
	if got := c.LRange(ctx, "l", 0, -1).Val(); !slices.Equal(got, []string{"b", "a", "c"}) {
		t.Fatalf("LRANGE = %q, want [b a c]", got)
	}
	if got := c.RPopCount(ctx, "l", 2).Val(); !slices.Equal(got, []string{"c", "a"}) {
		t.Fatalf("RPOP 2 = %q, want [c a]", got)
	}
	if got := c.LPop(ctx, "l").Val(); got != "b" {
		t.Fatalf("LPOP = %q, want b", got)
	}
	if err := c.LPop(ctx, "l").Err(); !errors.Is(err, redis.Nil) {
		t.Fatalf("LPOP on the emptied list: err = %v, want redis.Nil", err)
	}
	if got := c.Type(ctx, "l").Val(); got != "none" {
		t.Fatalf("TYPE = %q, want none", got)
	}
	c.Set(ctx, "s", "v", 0)
	err := c.LPush(ctx, "s", "x").Err()
	if fmt.Sprint(err) != "WRONGTYPE Operation against a key holding the wrong kind of value" {
		t.Fatalf("LPUSH on a string: err = %v, want WRONGTYPE", err)
	}
}

// A list used as a queue by many clients at once: every item pushed must be
// popped exactly once. Run with -race.
func TestConcurrentQueueLosesAndRepeatsNothing(t *testing.T) {
	c := newRedisClient(t, store.New())
	ctx := context.Background()
	const producers, perProducer = 100, 100
	var wg sync.WaitGroup
	for p := range producers {
		wg.Go(func() {
			for i := range perProducer {
				if err := c.RPush(ctx, "queue", strconv.Itoa(p*perProducer+i)).Err(); err != nil {
					t.Error(err)
					return
				}
			}
		})
	}
	var mu sync.Mutex
	seen := make(map[string]int)
	var popped atomic.Int64
	for range 100 {
		wg.Go(func() {
			for popped.Load() < producers*perProducer {
				v, err := c.LPop(ctx, "queue").Result()
				if errors.Is(err, redis.Nil) {
					continue // empty for now; producers are still pushing
				}
				if err != nil {
					t.Error(err)
					return
				}
				popped.Add(1)
				mu.Lock()
				seen[v]++
				mu.Unlock()
			}
		})
	}
	wg.Wait()
	if len(seen) != producers*perProducer {
		t.Fatalf("%d distinct items popped, want %d", len(seen), producers*perProducer)
	}
	for v, n := range seen {
		if n != 1 {
			t.Fatalf("item %s popped %d times", v, n)
		}
	}
}
