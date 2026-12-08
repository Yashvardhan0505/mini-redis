package store

import (
	"math/rand/v2"
	"slices"
	"strconv"
	"testing"
)

// TestListMatchesASlice drives the two-slice deque with random pushes and
// pops at both ends and checks it against a plain slice after every step.
func TestListMatchesASlice(t *testing.T) {
	r := rand.New(rand.NewPCG(1, 2))
	var l list
	var want []string
	for i := range 20_000 {
		left := r.IntN(2) == 0
		if len(want) == 0 || r.IntN(5) < 3 { // grow a bit more often than shrink
			v := strconv.Itoa(i)
			l.push(left, v)
			if left {
				want = slices.Insert(want, 0, v)
			} else {
				want = append(want, v)
			}
		} else {
			var w string
			if left {
				w, want = want[0], want[1:]
			} else {
				w, want = want[len(want)-1], want[:len(want)-1]
			}
			if got := l.pop(left); got != w {
				t.Fatalf("step %d: pop(left=%v) = %q, want %q", i, left, got, w)
			}
		}
		if l.len() != len(want) {
			t.Fatalf("step %d: len %d, want %d", i, l.len(), len(want))
		}
		if i%100 == 0 && !slices.Equal(l.items(), want) {
			t.Fatalf("step %d: items differ", i)
		}
	}
}
