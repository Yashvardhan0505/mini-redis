package commands

import (
	"strings"
	"testing"
	"time"
)

func TestGlobMatch(t *testing.T) {
	tests := []struct {
		pattern, s string
		want       bool
	}{
		{"", "", true},
		{"", "a", false},
		{"*", "abc", true},
		{"*", "", false}, // Redis quirk; KEYS * still lists "" via its shortcut
		{"a*", "a", true},
		{"a**b", "ab", true},
		{"a*c", "abbbc", true},
		{"a*c", "abd", false},
		{"*/*", "a/b", true}, // '/' is not special, unlike path.Match
		{"a?c", "abc", true},
		{"a?c", "ac", false},
		{"h[ae]llo", "hello", true},
		{"h[ae]llo", "hallo", true},
		{"h[ae]llo", "hillo", false},
		{"h[^e]llo", "hallo", true},
		{"h[^e]llo", "hello", false},
		{"h[a-b]llo", "hbllo", true},
		{"h[a-b]llo", "hcllo", false},
		{"h[b-a]llo", "hallo", true}, // reversed range
		{"[\\]]", "]", true},
		{"[]", "]", false},
		{"[abc", "b", true}, // unclosed '[' still matches, as in Redis
		{"[abc", "ab", false},
		{"a[", "a[", false},
		{"\\*", "*", true},
		{"\\*", "a", false},
		{"a\\", "a\\", true}, // a lone trailing backslash is literal
		{"\\a\\b", "ab", true},
	}
	for _, tt := range tests {
		if got := globMatch(tt.pattern, tt.s); got != tt.want {
			t.Errorf("globMatch(%q, %q) = %v, want %v", tt.pattern, tt.s, got, tt.want)
		}
	}
}

// Without Redis's skipLonger guard this pattern takes exponential time.
func TestGlobMatchIsFastOnManyStars(t *testing.T) {
	start := time.Now()
	if globMatch(strings.Repeat("a*", 30)+"b", strings.Repeat("a", 5000)) {
		t.Fatal("unexpected match")
	}
	if d := time.Since(start); d > time.Second {
		t.Fatalf("took %v", d)
	}
}

// FuzzGlobMatch: the matcher must never panic, and a pattern that escapes
// every byte of s must match s exactly.
func FuzzGlobMatch(f *testing.F) {
	f.Add("h[a-c]*?\\", "hello")
	f.Add("[^", "x")
	f.Fuzz(func(t *testing.T, pattern, s string) {
		globMatch(pattern, s)
		var lit strings.Builder
		for i := 0; i < len(s); i++ {
			lit.WriteByte('\\')
			lit.WriteByte(s[i])
		}
		if !globMatch(lit.String(), s) {
			t.Fatalf("escaped %q does not match itself", s)
		}
	})
}
