package aof

import (
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Yashvardhan0505/mini-redis/internal/commands"
	"github.com/Yashvardhan0505/mini-redis/internal/store"
)

// run executes one command the way a client would and returns the reply.
func run(t *testing.T, db *store.Store, args ...string) string {
	t.Helper()
	return string(commands.Execute(db, nil, args))
}

// dump lists every live key as "key=value@expireAt", for comparing stores.
func dump(db *store.Store) map[string]string {
	m := map[string]string{}
	db.Snapshot(func() {}, func(k, v string, items []string, at int64) {
		if items != nil {
			v = "list" + fmt.Sprint(items)
		}
		m[k] = v + "@" + strconv.FormatInt(at, 10)
	})
	return m
}

func equal(a, b map[string]string) bool {
	if len(a) != len(b) {
		return false
	}
	for k, v := range a {
		if b[k] != v {
			return false
		}
	}
	return true
}

// reopen loads path into a new store and closes the log again.
func reopen(t *testing.T, path string, now func() int64) *store.Store {
	t.Helper()
	db := store.NewWithClock(now)
	l, err := Open(path, Always, db)
	if err != nil {
		t.Fatal(err)
	}
	if err := l.Close(); err != nil {
		t.Fatal(err)
	}
	return db
}

func fakeClock() (*atomic.Int64, func() int64) {
	var now atomic.Int64
	now.Store(1_000_000)
	return &now, now.Load
}

func TestReplayRebuildsTheSameKeys(t *testing.T) {
	path := filepath.Join(t.TempDir(), "appendonly.aof")
	now, clock := fakeClock()
	db := store.NewWithClock(clock)
	l, err := Open(path, Always, db)
	if err != nil {
		t.Fatal(err)
	}
	for _, c := range [][]string{
		{"SET", "plain", "v"},
		{"SET", "ttl", "v", "EX", "100"},
		{"SET", "counter", "41", "PX", "5000"},
		{"INCR", "counter"}, // keeps its expiry
		{"SET", "gone", "v"},
		{"DEL", "gone"},
		{"SET", "later", "v"},
		{"PEXPIRE", "later", "2000"},
		{"SET", "past", "v"},
		{"EXPIRE", "past", "-1"}, // deletes it
		{"SET", "odd\r\nkey", "bytes\x00and\r\n"},
		{"SET", "nx", "first", "NX"},
		{"SET", "nx", "refused", "NX"}, // not applied, so not logged
	} {
		run(t, db, c...)
	}
	want := dump(db)
	if err := l.Close(); err != nil {
		t.Fatal(err)
	}

	got := reopen(t, path, clock)
	if !equal(dump(got), want) {
		t.Fatalf("after replay:\n got %v\nwant %v", dump(got), want)
	}
	if want["counter"] != "42@1005000" {
		t.Fatalf("counter = %q, want 42 expiring at 1005000", want["counter"])
	}

	// Keys whose time ran out while the server was down stay gone.
	now.Add(3000)
	got = reopen(t, path, clock)
	if _, ok := dump(got)["later"]; ok {
		t.Fatal("key that expired while down came back")
	}
	if run(t, got, "GET", "counter") != "$2\r\n42\r\n" {
		t.Fatal("counter lost before its expiry")
	}
}

// A TTL that was extended must survive a restart that happens after the
// first TTL ran out: the replayed SET is already expired, and the later
// PEXPIREAT must still bring it back to life. Sessions refreshed on every
// request depend on this.
func TestRefreshedTTLSurvivesRestart(t *testing.T) {
	path := filepath.Join(t.TempDir(), "appendonly.aof")
	now, clock := fakeClock()
	db := store.NewWithClock(clock)
	l, err := Open(path, Always, db)
	if err != nil {
		t.Fatal(err)
	}
	run(t, db, "SET", "session", "v", "PX", "1000")
	now.Add(500)
	run(t, db, "PEXPIRE", "session", "60000")
	run(t, db, "SET", "dead", "v", "PX", "1000") // not extended: must stay gone
	if err := l.Close(); err != nil {
		t.Fatal(err)
	}

	now.Add(2000) // the first TTL has passed, the extended one has not
	got := reopen(t, path, clock)
	if r := run(t, got, "GET", "session"); r != "$1\r\nv\r\n" {
		t.Fatalf("GET session = %q, want v", r)
	}
	if r := run(t, got, "PTTL", "session"); r != ":58000\r\n" {
		t.Fatalf("PTTL session = %q, want 58000", r)
	}
	if r := run(t, got, "GET", "dead"); r != "$-1\r\n" {
		t.Fatalf("GET dead = %q, want nil", r)
	}
}

// A failed automatic rewrite must wait for the file to double again, not
// start over on the next write (each try pauses every client).
func TestFailedRewriteWaitsBeforeRetrying(t *testing.T) {
	path := filepath.Join(t.TempDir(), "appendonly.aof")
	// A non-empty directory where the rewrite wants its temp file makes it fail.
	if err := os.MkdirAll(filepath.Join(path+".rewrite", "x"), 0o755); err != nil {
		t.Fatal(err)
	}
	db := store.New()
	l, err := Open(path, EverySec, db)
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	l.mu.Lock()
	l.rewriteMin = 1
	l.mu.Unlock()

	run(t, db, "SET", "k", "v")
	if err := l.Flush(); err != nil { // triggers the rewrite, which fails
		t.Fatal(err)
	}
	deadline := time.Now().Add(5 * time.Second)
	for {
		l.mu.Lock()
		base, size := l.base, l.size
		l.mu.Unlock()
		if base == size && base > 0 {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("after a failed rewrite base = %d, size = %d; want base = size, so the next try waits", base, size)
		}
		time.Sleep(time.Millisecond)
	}
}

// A crash mid-write leaves half a command at the end. Like Redis's
// aof-load-truncated, it is dropped and the rest loads.
func TestPartialLastCommandIsDropped(t *testing.T) {
	path := filepath.Join(t.TempDir(), "appendonly.aof")
	full := "*3\r\n$3\r\nSET\r\n$1\r\na\r\n$1\r\n1\r\n"
	if err := os.WriteFile(path, []byte(full+"*3\r\n$3\r\nSET\r\n$1\r\nb\r\n$5\r\nhal"), 0o644); err != nil {
		t.Fatal(err)
	}
	db := store.New()
	l, err := Open(path, Always, db)
	if err != nil {
		t.Fatal(err)
	}
	run(t, db, "SET", "c", "3")
	if err := l.Close(); err != nil {
		t.Fatal(err)
	}
	if got := dump(reopen(t, path, db.Now)); !equal(got, map[string]string{"a": "1@0", "c": "3@0"}) {
		t.Fatalf("got %v, want a and c", got)
	}
}

func TestDamagedFileRefusesToLoad(t *testing.T) {
	for name, data := range map[string]string{
		"not RESP":        "*1\r\n$4\r\nPING\r\nhello\r\n*1\r\n$4\r\nPING\r\n",
		"unknown command": "*1\r\n$4\r\nNOPE\r\n",
	} {
		path := filepath.Join(t.TempDir(), "appendonly.aof")
		os.WriteFile(path, []byte(data), 0o644)
		if _, err := Open(path, Always, store.New()); err == nil {
			t.Errorf("%s: loaded a damaged file", name)
		}
	}
}

func TestRewriteCompacts(t *testing.T) {
	path := filepath.Join(t.TempDir(), "appendonly.aof")
	db := store.New()
	l, err := Open(path, EverySec, db)
	if err != nil {
		t.Fatal(err)
	}
	for range 1000 {
		run(t, db, "INCR", "counter")
	}
	run(t, db, "SET", "ttl", "v", "EX", "100")
	run(t, db, "SET", "gone", "v")
	run(t, db, "DEL", "gone")
	l.Flush()
	before := fileSize(t, path)
	if err := l.Rewrite(); err != nil {
		t.Fatal(err)
	}
	after := fileSize(t, path)
	run(t, db, "INCR", "counter") // still logging after the swap
	want := dump(db)
	if err := l.Close(); err != nil {
		t.Fatal(err)
	}
	if after*20 > before {
		t.Errorf("rewrite shrank %d bytes only to %d", before, after)
	}
	if got := dump(reopen(t, path, db.Now)); !equal(got, want) {
		t.Fatalf("after rewrite:\n got %v\nwant %v", got, want)
	}
}

// Writes that land while a rewrite runs must reach the new file. Run with
// -race; rewrites are also triggered automatically by a tiny size limit.
func TestRewriteWhileClientsWrite(t *testing.T) {
	path := filepath.Join(t.TempDir(), "appendonly.aof")
	db := store.New()
	l, err := Open(path, Always, db)
	if err != nil {
		t.Fatal(err)
	}
	l.mu.Lock()
	l.rewriteMin = 4096 // rewrite on its own every time the file doubles
	l.mu.Unlock()

	var wg sync.WaitGroup
	for w := range 8 {
		wg.Go(func() {
			for i := range 300 {
				k := "k" + strconv.Itoa(i%50)
				switch i % 3 {
				case 0:
					run(t, db, "SET", k, strconv.Itoa(w))
				case 1:
					run(t, db, "DEL", "k"+strconv.Itoa(i%7))
				case 2:
					run(t, db, "PEXPIRE", k, "100000")
				}
				if err := l.Flush(); err != nil {
					t.Error(err)
					return
				}
			}
		})
	}
	for range 5 {
		if err := l.Rewrite(); err != nil {
			t.Fatal(err)
		}
	}
	wg.Wait()
	want := dump(db)
	if err := l.Close(); err != nil {
		t.Fatal(err)
	}
	if got := dump(reopen(t, path, db.Now)); !equal(got, want) {
		t.Fatalf("after concurrent rewrites:\n got %v\nwant %v", got, want)
	}
}

func fileSize(t *testing.T, path string) int64 {
	t.Helper()
	fi, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	return fi.Size()
}

func TestListsReplayAndRewrite(t *testing.T) {
	path := filepath.Join(t.TempDir(), "appendonly.aof")
	now, clock := fakeClock()
	db := store.NewWithClock(clock)
	l, err := Open(path, Always, db)
	if err != nil {
		t.Fatal(err)
	}
	for i := range 150 { // more than one 64-item RPUSH batch in the rewrite
		run(t, db, "RPUSH", "big", strconv.Itoa(i))
	}
	run(t, db, "LPUSH", "big", "head")
	run(t, db, "LPOP", "big", "2")
	run(t, db, "RPOP", "big")
	run(t, db, "PEXPIRE", "big", "60000")
	run(t, db, "RPUSH", "gone", "x")
	run(t, db, "RPOP", "gone") // emptied: deleted

	// A list expires, then a new one is pushed under the same name. Replay
	// pauses expiry, so it needs the DEL logged when the old one expired.
	run(t, db, "RPUSH", "q", "old1", "old2")
	run(t, db, "PEXPIRE", "q", "100")
	now.Add(200)
	run(t, db, "RPUSH", "q", "new")

	want := dump(db)
	if err := l.Close(); err != nil {
		t.Fatal(err)
	}
	if want["q"] != "list[new]@0" {
		t.Fatalf("live q = %q, want just [new]", want["q"])
	}
	if got := dump(reopen(t, path, clock)); !equal(got, want) {
		t.Fatalf("after replay:\n got %v\nwant %v", got, want)
	}

	// The rewritten file must rebuild the same lists, expiry included.
	db = store.NewWithClock(clock)
	l, err = Open(path, Always, db)
	if err != nil {
		t.Fatal(err)
	}
	if err := l.Rewrite(); err != nil {
		t.Fatal(err)
	}
	if err := l.Close(); err != nil {
		t.Fatal(err)
	}
	if got := dump(reopen(t, path, clock)); !equal(got, want) {
		t.Fatalf("after rewrite:\n got %v\nwant %v", got, want)
	}
}
