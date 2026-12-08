package store

import (
	"errors"
	"strconv"
)

// ErrWrongType is Redis's exact error for a command used on the wrong type of key.
var ErrWrongType = errors.New("WRONGTYPE Operation against a key holding the wrong kind of value")

// list is a double-ended queue: front holds the first items in reverse order,
// back the rest in order. Pushing and popping at either end and reading any
// index are O(1). Popped slots are cleared so their strings can be freed.
//
// shortcut: a list that grew big and then shrank keeps its peak capacity
// until it is emptied (and deleted); trim it if a profile shows it matters (step 9's did not).
type list struct{ front, back []string }

func (l *list) len() int { return len(l.front) + len(l.back) }

func (l *list) at(i int) string {
	if i < len(l.front) {
		return l.front[len(l.front)-1-i]
	}
	return l.back[i-len(l.front)]
}

func (l *list) push(left bool, v string) {
	if left {
		l.front = append(l.front, v)
	} else {
		l.back = append(l.back, v)
	}
}

// pop removes and returns the first (left) or last item. The list must not be empty.
func (l *list) pop(left bool) string {
	near, far := &l.back, &l.front
	if left {
		near, far = &l.front, &l.back
	}
	if n := len(*near); n > 0 { // the end of near is this end of the list
		v := (*near)[n-1]
		(*near)[n-1] = ""
		*near = (*near)[:n-1]
		return v
	}
	v := (*far)[0] // near is empty, so this end is the start of far
	(*far)[0] = ""
	*far = (*far)[1:]
	return v
}

func (l *list) items() []string {
	out := make([]string, l.len())
	for i := range out {
		out[i] = l.at(i)
	}
	return out
}

// lookupList returns key's list, or nil if key does not exist.
// The caller must hold s.mu.
func (s *Store) lookupList(key string, now int64) (*list, error) {
	v, ok := s.lookup(key, now)
	if !ok {
		return nil, nil
	}
	l, isList := v.(*list)
	if !isList {
		return nil, ErrWrongType
	}
	return l, nil
}

// Push adds values one by one to the head (left) or tail of key's list,
// creating it if needed, and returns the new length. LPUSH k a b gives [b a].
func (s *Store) Push(key string, left bool, values ...string) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	l, err := s.lookupList(key, s.now())
	if err != nil {
		return 0, err
	}
	if l == nil {
		l = &list{}
		s.data[key] = l
	}
	for _, v := range values {
		l.push(left, v)
	}
	if s.log != nil { // don't copy the arguments when nothing is logged
		name := "RPUSH"
		if left {
			name = "LPUSH"
		}
		s.record(append([]string{name, key}, values...)...)
	}
	return l.len(), nil
}

// Pop removes up to count items from the head (left) or tail of key's list
// and returns them in the order they were removed. exists is false if there
// is no such key. An emptied list is deleted, like Redis.
func (s *Store) Pop(key string, left bool, count int) (items []string, exists bool, err error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	l, err := s.lookupList(key, s.now())
	if l == nil {
		return nil, false, err
	}
	items = make([]string, min(count, l.len()))
	for i := range items {
		items[i] = l.pop(left)
	}
	if len(items) > 0 && s.log != nil {
		name := "RPOP"
		if left {
			name = "LPOP"
		}
		s.record(name, key, strconv.Itoa(len(items)))
	}
	if l.len() == 0 {
		s.remove(key)
	}
	return items, true, nil
}

// Range returns the items of key's list from start to stop, both included.
// Like Redis's LRANGE, negative indexes count from the end (-1 is the last
// item) and out-of-range indexes are clamped. A missing key is an empty list.
func (s *Store) Range(key string, start, stop int64) ([]string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	l, err := s.lookupList(key, s.now())
	if l == nil {
		return nil, err
	}
	n := int64(l.len())
	if start < 0 {
		start = max(n+start, 0)
	}
	if stop < 0 {
		stop += n
	}
	stop = min(stop, n-1)
	if start > stop {
		return nil, nil
	}
	out := make([]string, 0, stop-start+1)
	for i := start; i <= stop; i++ {
		out = append(out, l.at(int(i)))
	}
	return out, nil
}

// Len returns the length of key's list; a missing key has length 0.
func (s *Store) Len(key string) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	l, err := s.lookupList(key, s.now())
	if l == nil {
		return 0, err
	}
	return l.len(), nil
}

// Type returns "string", "list" or "none", like Redis's TYPE.
func (s *Store) Type(key string) string {
	s.mu.Lock()
	defer s.mu.Unlock()
	v, _ := s.lookup(key, s.now())
	switch v.(type) {
	case *list:
		return "list"
	case string:
		return "string"
	}
	return "none" // v is nil: no such key
}
