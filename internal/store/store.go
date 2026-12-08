// Package store holds the keyspace shared by all clients.
package store

import "sync"

// Store is safe for use by many goroutines. One mutex guards everything, so
// each method is atomic. A command that reads then writes (like INCR) must use
// one method that does both under the lock; Get then Set would lose updates.
type Store struct {
	mu   sync.Mutex
	data map[string]string
}

// New returns an empty store.
func New() *Store {
	return &Store{data: make(map[string]string)}
}

// Get returns the value of key and whether it exists.
func (s *Store) Get(key string) (string, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	v, ok := s.data[key]
	return v, ok
}

// Set stores value under key, replacing any old value.
func (s *Store) Set(key, value string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.data[key] = value
}
