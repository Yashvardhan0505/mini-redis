// Package store holds the keyspace shared by all clients.
package store

import (
	"strconv"
	"sync"
	"time"
)

// Store is safe for use by many goroutines. One mutex guards everything, so
// each method is atomic. A command that reads then writes (like INCR) must use
// one method that does both under the lock; Get then Set would lose updates.
type Store struct {
	mu sync.Mutex
	// shortcut: Go maps never shrink, so after mass deletes data keeps its peak
	// memory; rebuild it like expires if a profile shows it matters (step 9's did not).
	data    map[string]any   // each value is a string or a *list
	expires map[string]int64 // key -> expiry in Unix ms, only for keys that have one
	// expiresPeak is the most entries expires has held since it was last
	// rebuilt; see shrinkExpires.
	expiresPeak int
	now         func() int64 // clock in Unix ms; tests pass a fake one
	log         func(args ...string)
}

// New returns an empty store that uses the wall clock.
func New() *Store {
	return NewWithClock(func() int64 { return time.Now().UnixMilli() })
}

// NewWithClock returns an empty store that reads time from now (Unix ms),
// so tests can move time forward instantly instead of sleeping.
func NewWithClock(now func() int64) *Store {
	return &Store{data: make(map[string]any), expires: make(map[string]int64), now: now}
}

// Now returns the store's current time in Unix milliseconds.
func (s *Store) Now() int64 { return s.now() }

// isExpired matches Redis (db.c keyIsExpired): a key is still alive in the
// exact millisecond it expires, so it is expired only when now > expireAt.
func isExpired(expireAt, now int64) bool { return now > expireAt }

// remove deletes key and its expiry. The caller must hold s.mu.
func (s *Store) remove(key string) {
	delete(s.data, key)
	delete(s.expires, key)
}

// setExpire records key's expiry. The caller must hold s.mu.
func (s *Store) setExpire(key string, at int64) {
	s.expires[key] = at
	s.expiresPeak = max(s.expiresPeak, len(s.expires))
}

// lookup returns key's value, deleting it first if it has expired at time now
// (lazy expiry, like Redis). Each method reads the clock once and passes it
// here, like Redis's one time snapshot per command. The caller must hold s.mu.
func (s *Store) lookup(key string, now int64) (any, bool) {
	if at, ok := s.expires[key]; ok && isExpired(at, now) {
		s.expireKey(key)
		return nil, false
	}
	v, ok := s.data[key]
	return v, ok
}

// expireKey deletes a key whose time is up and logs a DEL, like Redis. Without
// the DEL, a replay (which pauses expiry) would still hold the old list when a
// later LPUSH re-created the key, and push onto it. The caller must hold s.mu.
func (s *Store) expireKey(key string) {
	s.remove(key)
	s.record("DEL", key)
}

// SetLog makes every change call log under the lock, so a log such as the AOF
// sees changes in the exact order they happened. Strings and expiries are
// logged by their effect (SET with an absolute expiry, PEXPIREAT), so
// replaying them later gives the same keys however much time has passed;
// list commands and deletions (DEL, also for expired keys) are logged as they
// ran. Call SetLog before the store is shared.
func (s *Store) SetLog(log func(args ...string)) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.log = log
}

// Load runs fn with expiry paused, like Redis while it loads its AOF: the
// clock reads as 0 (1970; logged times are always later), so no key counts as
// expired and a past PEXPIREAT only sets the expiry. Otherwise "SET k v PXAT <past>" then a
// later PEXPIREAT that extended it would find the key gone. Keys whose time
// is up expire normally afterwards. Call Load before the store is shared.
func (s *Store) Load(fn func()) {
	now := s.now
	s.now = func() int64 { return 0 }
	defer func() { s.now = now }()
	fn()
}

// record logs one change, if there is a log. The caller must hold s.mu.
func (s *Store) record(args ...string) {
	if s.log != nil {
		s.log(args...)
	}
}

// recordSet logs key's current value and expiry. The caller must hold s.mu.
func (s *Store) recordSet(key string) {
	if s.log == nil {
		return // don't build an entry nobody logs (the profile caught this)
	}
	if at, ok := s.expires[key]; ok {
		s.record("SET", key, s.data[key].(string), "PXAT", strconv.FormatInt(at, 10))
	} else {
		s.record("SET", key, s.data[key].(string))
	}
}

// Get returns the value of key and whether it exists, or ErrWrongType if
// key holds a list.
func (s *Store) Get(key string) (string, bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	v, ok := s.lookup(key, s.now())
	if !ok {
		return "", false, nil
	}
	str, isStr := v.(string)
	if !isStr {
		return "", false, ErrWrongType
	}
	return str, true, nil
}

// SetOptions are SET's conditions and expiry.
type SetOptions struct {
	NX       bool  // only set if the key does not exist
	XX       bool  // only set if the key already exists
	ExpireAt int64 // Unix ms; 0 means no expiry (and clears any old one)
}

// Set stores value under key and reports whether it did; NX or XX can stop it.
func (s *Store) Set(key, value string, opt SetOptions) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	_, exists := s.lookup(key, s.now())
	if (opt.NX && exists) || (opt.XX && !exists) {
		return false
	}
	s.data[key] = value
	if opt.ExpireAt != 0 {
		s.setExpire(key, opt.ExpireAt)
	} else {
		delete(s.expires, key)
	}
	s.recordSet(key)
	return true
}

// Update atomically replaces key's value with fn(old, exists), keeping any
// expiry. If fn returns an error, nothing changes. A list gets ErrWrongType.
func (s *Store) Update(key string, fn func(old string, exists bool) (string, error)) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	old, ok := s.lookup(key, s.now())
	str, isStr := old.(string)
	if ok && !isStr {
		return ErrWrongType
	}
	v, err := fn(str, ok)
	if err != nil {
		return err
	}
	s.data[key] = v
	s.recordSet(key)
	return nil
}

// Del deletes keys and returns how many existed.
func (s *Store) Del(keys ...string) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	now, n := s.now(), 0
	for _, k := range keys {
		if _, ok := s.lookup(k, now); ok {
			s.remove(k)
			s.record("DEL", k)
			n++
		}
	}
	return n
}

// Exists counts how many of keys exist. A key named twice counts twice, like Redis.
func (s *Store) Exists(keys ...string) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	now, n := s.now(), 0
	for _, k := range keys {
		if _, ok := s.lookup(k, now); ok {
			n++
		}
	}
	return n
}

// Keys returns every live key for which match returns true, in no set order.
// Like Redis, it skips expired keys without deleting them.
func (s *Store) Keys(match func(key string) bool) []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	now := s.now()
	var keys []string
	for k := range s.data {
		if at, ok := s.expires[k]; ok && isExpired(at, now) {
			continue
		}
		if match(k) {
			keys = append(keys, k)
		}
	}
	return keys
}

// Expire sets key to expire at the Unix ms time at, if allow agrees. now is
// the time the command computed at from, so one clock reading is used
// throughout, like Redis. allow sees the current expiry (hasTTL is false if
// there is none); it is how EXPIRE's NX/XX/GT/LT options are applied
// atomically. It returns false if the key does not exist or allow refuses. A
// time that is already due deletes the key at once, like Redis (expire.c
// checkAlreadyExpired: at <= now).
func (s *Store) Expire(key string, at, now int64, allow func(current int64, hasTTL bool) bool) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, ok := s.lookup(key, now); !ok {
		return false
	}
	current, hasTTL := s.expires[key]
	if !allow(current, hasTTL) {
		return false
	}
	if at <= now {
		s.remove(key)
		s.record("DEL", key)
	} else {
		s.setExpire(key, at)
		s.record("PEXPIREAT", key, strconv.FormatInt(at, 10))
	}
	return true
}

// Snapshot calls begin, then each for every live key, all under the lock, so
// it sees one moment and no change can slip between begin and the keys. A
// string key comes with its value and items nil; a list key with its items
// in order. expireAt is 0 if the key has no expiry.
func (s *Store) Snapshot(begin func(), each func(key, value string, items []string, expireAt int64)) {
	s.mu.Lock()
	defer s.mu.Unlock()
	begin()
	now := s.now()
	for k, v := range s.data {
		at, ok := s.expires[k]
		if ok && isExpired(at, now) {
			continue
		}
		switch v := v.(type) {
		case string:
			each(k, v, nil, at)
		case *list:
			each(k, "", v.items(), at)
		}
	}
}

// TTL returns key's remaining time to live in ms, -1 if it has no expiry,
// or -2 if it does not exist, like Redis's PTTL.
func (s *Store) TTL(key string) int64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	now := s.now()
	if _, ok := s.lookup(key, now); !ok {
		return -2
	}
	at, ok := s.expires[key]
	if !ok {
		return -1
	}
	return max(at-now, 0)
}

// Redis's active expiry settings (expire.c): sample 20 keys that have an
// expiry; keep sampling while more than 10% of a sample was expired.
const (
	samplePerLoop    = 20
	acceptStalePerc  = 10
	cycleBudgetShare = 4 // spend at most 1/4 of each interval, like Redis's 25%
	// Rebuild expires once it holds under a quarter of its peak (and the peak
	// was big enough to matter), so sampling stops stepping over empty slots.
	shrinkMinPeak = 4096
)

// expireSample checks up to n keys that have an expiry and deletes the expired
// ones. Go's map iteration starts at a random place each time, which gives a
// cheap random sample.
func (s *Store) expireSample(n int) (sampled, expired int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	now := s.now()
	for k, at := range s.expires {
		if sampled == n {
			break
		}
		sampled++
		if isExpired(at, now) {
			s.expireKey(k)
			expired++
		}
	}
	s.shrinkExpires()
	return sampled, expired
}

// shrinkExpires copies expires into a right-sized map when it has emptied out.
// Go maps never shrink: after a million keys expire, the old map still has a
// million slots, and each 20-key sample had to step over them (measured about
// 2.7 ms with every client waiting). One copy costs about one such sample.
// The caller must hold s.mu.
func (s *Store) shrinkExpires() {
	if s.expiresPeak <= shrinkMinPeak || len(s.expires)*4 >= s.expiresPeak {
		return
	}
	fresh := make(map[string]int64, len(s.expires))
	for k, at := range s.expires {
		fresh[k] = at
	}
	s.expires = fresh
	s.expiresPeak = len(fresh)
}

// activeExpireCycle samples and deletes expired keys until a sample is mostly
// live or the time budget runs out. The lock is released between samples, so
// clients are never blocked for long.
func (s *Store) activeExpireCycle(budget time.Duration) {
	start := time.Now()
	for {
		sampled, expired := s.expireSample(samplePerLoop)
		if sampled == 0 || expired*100/sampled <= acceptStalePerc || time.Since(start) > budget {
			return
		}
	}
}

// StartActiveExpiry runs an expiry cycle every interval in the background, so
// expired keys that nobody reads again are still removed. Call stop to end it.
func (s *Store) StartActiveExpiry(interval time.Duration) (stop func()) {
	done := make(chan struct{})
	go func() {
		t := time.NewTicker(interval)
		defer t.Stop()
		for {
			select {
			case <-done:
				return
			case <-t.C:
				s.activeExpireCycle(interval / cycleBudgetShare)
			}
		}
	}()
	return func() { close(done) }
}
