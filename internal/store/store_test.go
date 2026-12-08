package store

import (
	"strconv"
	"sync/atomic"
	"testing"
	"time"
)

// fakeStore returns a store whose clock only moves when the test says so.
func fakeStore() (*Store, *atomic.Int64) {
	var now atomic.Int64
	now.Store(1_000_000)
	return NewWithClock(now.Load), &now
}

func (s *Store) sizes() (data, expires int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.data), len(s.expires)
}

func TestExpiredKeysAreGone(t *testing.T) {
	s, now := fakeStore()
	s.Set("short", "v", SetOptions{ExpireAt: now.Load() + 10})
	s.Set("long", "v", SetOptions{ExpireAt: now.Load() + 60_000})
	now.Add(11)

	if _, ok, _ := s.Get("short"); ok {
		t.Error("Get returned an expired key")
	}
	if n := s.Exists("short", "long"); n != 1 {
		t.Errorf("Exists = %d, want 1", n)
	}
	if keys := s.Keys(func(string) bool { return true }); len(keys) != 1 || keys[0] != "long" {
		t.Errorf("Keys = %q, want [long]", keys)
	}
	if !s.Set("short", "new", SetOptions{NX: true}) {
		t.Error("SET NX refused an expired key")
	}
}

// Redis keeps a key alive in the exact millisecond it expires (now > expireAt).
func TestExpiryBoundaryMatchesRedis(t *testing.T) {
	s, now := fakeStore()
	s.Set("k", "v", SetOptions{ExpireAt: now.Load() + 10})
	now.Add(10)
	if _, ok, _ := s.Get("k"); !ok {
		t.Fatal("gone at now == expireAt; Redis keeps it")
	}
	now.Add(1)
	if _, ok, _ := s.Get("k"); ok {
		t.Fatal("still there at now > expireAt")
	}
}

func TestUpdateKeepsExpiry(t *testing.T) {
	s, now := fakeStore()
	s.Set("k", "1", SetOptions{ExpireAt: now.Load() + 5000})
	s.Update("k", func(old string, _ bool) (string, error) { return old + "0", nil })
	if v, _, _ := s.Get("k"); v != "10" || s.TTL("k") != 5000 {
		t.Fatalf("got %q with TTL %d, want 10 with TTL 5000", v, s.TTL("k"))
	}
}

func TestPlainSetClearsExpiry(t *testing.T) {
	s, now := fakeStore()
	s.Set("k", "1", SetOptions{ExpireAt: now.Load() + 5000})
	s.Set("k", "2", SetOptions{})
	if ttl := s.TTL("k"); ttl != -1 {
		t.Fatalf("TTL = %d, want -1", ttl)
	}
}

func TestExpireAndTTL(t *testing.T) {
	s, now := fakeStore()
	always := func(int64, bool) bool { return true }
	if s.Expire("missing", now.Load()+1000, now.Load(), always) || s.TTL("missing") != -2 {
		t.Fatal("missing key: want Expire false and TTL -2")
	}
	s.Set("k", "v", SetOptions{})
	if !s.Expire("k", now.Load()+1000, now.Load(), always) || s.TTL("k") != 1000 {
		t.Fatalf("TTL = %d, want 1000", s.TTL("k"))
	}
	if s.Expire("k", now.Load()+9, now.Load(), func(int64, bool) bool { return false }) || s.TTL("k") != 1000 {
		t.Fatal("a refused Expire changed the TTL")
	}
	if !s.Expire("k", now.Load(), now.Load(), always) || s.Exists("k") != 0 {
		t.Fatal("an expiry that is already due must delete the key at once")
	}
}

// TestActiveExpiryFreesMemory is step 5's proof: expired keys that nobody
// reads again are still removed, so memory does not grow with them.
func TestActiveExpiryFreesMemory(t *testing.T) {
	s, now := fakeStore()
	for i := range 10_000 {
		s.Set("tmp:"+strconv.Itoa(i), "v", SetOptions{ExpireAt: now.Load() + 1000})
	}
	for i := range 100 {
		s.Set("keep:"+strconv.Itoa(i), "v", SetOptions{})
	}
	now.Add(1001)

	s.activeExpireCycle(time.Hour) // no time limit, so it runs until nothing is stale
	if data, expires := s.sizes(); data != 100 || expires != 0 {
		t.Fatalf("after expiry: %d keys, %d expiries; want 100 and 0", data, expires)
	}
}

// The cycle stops once a sample is mostly live, so a few live keys with
// expiries don't make it scan forever.
func TestActiveExpiryStopsWhenMostlyLive(t *testing.T) {
	s, now := fakeStore()
	for i := range 1000 {
		s.Set(strconv.Itoa(i), "v", SetOptions{ExpireAt: now.Load() + 60_000})
	}
	s.activeExpireCycle(time.Hour)
	if data, _ := s.sizes(); data != 1000 {
		t.Fatalf("live keys were removed: %d left", data)
	}
}

func TestStartActiveExpiryRunsInBackground(t *testing.T) {
	s, now := fakeStore()
	for i := range 1000 {
		s.Set(strconv.Itoa(i), "v", SetOptions{ExpireAt: now.Load() + 10})
	}
	now.Add(11)
	stop := s.StartActiveExpiry(time.Millisecond)
	defer stop()

	deadline := time.Now().Add(5 * time.Second)
	for {
		if data, _ := s.sizes(); data == 0 {
			return
		}
		if time.Now().After(deadline) {
			data, _ := s.sizes()
			t.Fatalf("background expiry left %d expired keys", data)
		}
		time.Sleep(time.Millisecond)
	}
}

// After a mass expiry the index is rebuilt small, so later samples are cheap.
func TestExpiresIndexShrinksAfterMassExpiry(t *testing.T) {
	s, now := fakeStore()
	for i := range 10_000 {
		s.Set("tmp:"+strconv.Itoa(i), "v", SetOptions{ExpireAt: now.Load() + 10})
	}
	now.Add(11)
	s.activeExpireCycle(time.Hour) // every sample is all expired, so it empties the index

	s.mu.Lock()
	defer s.mu.Unlock()
	// It is rebuilt once it drops under a quarter of its 10,000 peak.
	if len(s.expires) != 0 || s.expiresPeak >= 10_000/4 {
		t.Fatalf("expires has %d keys with peak %d; want 0 keys and a rebuilt map", len(s.expires), s.expiresPeak)
	}
}

// A small index is never rebuilt: copying would cost more than it saves.
func TestSmallExpiresIndexIsNotRebuilt(t *testing.T) {
	s, now := fakeStore()
	for i := range 100 {
		s.Set(strconv.Itoa(i), "v", SetOptions{ExpireAt: now.Load() + 10})
	}
	now.Add(11)
	s.activeExpireCycle(time.Hour)
	if s.expiresPeak != 100 {
		t.Fatalf("peak = %d, want 100 (not rebuilt)", s.expiresPeak)
	}
}
