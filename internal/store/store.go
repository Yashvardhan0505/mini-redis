// Package store holds the keyspace shared by all clients.
package store

import (
	"sync"
	"time"
)

// Store is safe for use by many goroutines. One mutex guards everything, so
// each method is atomic. A command that reads then writes (like INCR) must use
// one method that does both under the lock; Get then Set would lose updates.
type Store struct {
	mu sync.Mutex
	// shortcut: Go maps never shrink, so memory stays at the peak key count
	// after mass deletes; rebuild the map when mostly empty if step 9 shows it matters.
	data map[string]entry
}

type entry struct {
	value    string
	expireAt int64 // Unix milliseconds; 0 means no expiry
}

// New returns an empty store.
func New() *Store {
	return &Store{data: make(map[string]entry)}
}

// NowMs is the clock used for expiry, in Unix milliseconds.
// shortcut: wall clock for now; step 5 makes it injectable so tests don't sleep.
func NowMs() int64 { return time.Now().UnixMilli() }

// expired reports whether e is past its expiry. Like Redis (db.c keyIsExpired),
// a key is still alive in the exact millisecond it expires: now > expireAt.
func (e entry) expired(now int64) bool {
	return e.expireAt != 0 && now > e.expireAt
}

// lookup returns the live entry for key, deleting it first if it has expired
// (lazy expiry, like Redis). The caller must hold s.mu.
func (s *Store) lookup(key string) (entry, bool) {
	e, ok := s.data[key]
	if ok && e.expired(NowMs()) {
		delete(s.data, key)
		return entry{}, false
	}
	return e, ok
}

// Get returns the value of key and whether it exists.
func (s *Store) Get(key string) (string, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	e, ok := s.lookup(key)
	return e.value, ok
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
	_, exists := s.lookup(key)
	if (opt.NX && exists) || (opt.XX && !exists) {
		return false
	}
	s.data[key] = entry{value: value, expireAt: opt.ExpireAt}
	return true
}

// Update atomically replaces key's value with fn(old, exists), keeping any
// expiry. If fn returns an error, nothing changes.
func (s *Store) Update(key string, fn func(old string, exists bool) (string, error)) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	e, ok := s.lookup(key)
	v, err := fn(e.value, ok)
	if err != nil {
		return err
	}
	e.value = v
	s.data[key] = e
	return nil
}

// Del deletes keys and returns how many existed.
func (s *Store) Del(keys ...string) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	n := 0
	for _, k := range keys {
		if _, ok := s.lookup(k); ok {
			delete(s.data, k)
			n++
		}
	}
	return n
}

// Exists counts how many of keys exist. A key named twice counts twice, like Redis.
func (s *Store) Exists(keys ...string) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	n := 0
	for _, k := range keys {
		if _, ok := s.lookup(k); ok {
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
	now := NowMs()
	var keys []string
	for k, e := range s.data {
		if !e.expired(now) && match(k) {
			keys = append(keys, k)
		}
	}
	return keys
}
