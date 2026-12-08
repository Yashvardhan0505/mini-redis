package store

import "testing"

func TestExpiredKeysAreGone(t *testing.T) {
	s := New()
	s.Set("old", "v", SetOptions{ExpireAt: NowMs() - 1})
	s.Set("live", "v", SetOptions{ExpireAt: NowMs() + 60_000})

	if _, ok := s.Get("old"); ok {
		t.Error("Get returned an expired key")
	}
	if n := s.Exists("old", "live"); n != 1 {
		t.Errorf("Exists = %d, want 1", n)
	}
	if keys := s.Keys(func(string) bool { return true }); len(keys) != 1 || keys[0] != "live" {
		t.Errorf("Keys = %q, want [live]", keys)
	}
	if !s.Set("old", "new", SetOptions{NX: true}) {
		t.Error("SET NX refused an expired key")
	}
}

func TestUpdateKeepsExpiry(t *testing.T) {
	s := New()
	at := NowMs() + 60_000
	s.Set("k", "1", SetOptions{ExpireAt: at})
	s.Update("k", func(old string, _ bool) (string, error) { return old + "0", nil })
	if e := s.data["k"]; e.value != "10" || e.expireAt != at {
		t.Fatalf("got %+v, want value 10 with expireAt %d", e, at)
	}
}

func TestPlainSetClearsExpiry(t *testing.T) {
	s := New()
	s.Set("k", "1", SetOptions{ExpireAt: NowMs() + 60_000})
	s.Set("k", "2", SetOptions{})
	if e := s.data["k"]; e.expireAt != 0 {
		t.Fatalf("expireAt = %d, want 0", e.expireAt)
	}
}

// Redis keeps a key alive in the exact millisecond it expires (now > expireAt).
func TestExpiryBoundaryMatchesRedis(t *testing.T) {
	e := entry{expireAt: 1000}
	if e.expired(1000) {
		t.Error("expired at now == expireAt; Redis keeps it")
	}
	if !e.expired(1001) {
		t.Error("not expired at now > expireAt")
	}
	if (entry{}).expired(1 << 62) {
		t.Error("a key without expiry expired")
	}
}
