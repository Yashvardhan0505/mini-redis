package commands

import (
	"strings"
	"sync/atomic"
	"testing"

	"github.com/Yashvardhan0505/mini-redis/internal/store"
)

func TestExecute(t *testing.T) {
	tests := []struct {
		args []string
		want string
	}{
		{[]string{"PING"}, "+PONG\r\n"},
		{[]string{"ping"}, "+PONG\r\n"},
		{[]string{"PING", "hi"}, "$2\r\nhi\r\n"},
		{[]string{"PING", "a", "b"}, "-ERR wrong number of arguments for 'ping' command\r\n"},
		{[]string{"ECHO", "a\r\nb"}, "$4\r\na\r\nb\r\n"},
		{[]string{"EcHo", ""}, "$0\r\n\r\n"},
		{[]string{"ECHO"}, "-ERR wrong number of arguments for 'echo' command\r\n"},
		{[]string{"ECHO", "a", "b"}, "-ERR wrong number of arguments for 'echo' command\r\n"},
		{[]string{"NOPE"}, "-ERR unknown command 'NOPE', with args beginning with: \r\n"},
		{[]string{"nope", "a", "b"}, "-ERR unknown command 'nope', with args beginning with: 'a' 'b' \r\n"},
		{[]string{"x", "a\nb"}, "-ERR unknown command 'x', with args beginning with: 'a b' \r\n"},
		// GET and SET run in order against one store.
		{[]string{"GET", "k"}, "$-1\r\n"},
		{[]string{"SET", "k", "v1"}, "+OK\r\n"},
		{[]string{"get", "k"}, "$2\r\nv1\r\n"},
		{[]string{"SET", "k", ""}, "+OK\r\n"},
		{[]string{"GET", "k"}, "$0\r\n\r\n"},
		{[]string{"GET", "K"}, "$-1\r\n"}, // keys are case-sensitive
		{[]string{"SET", "k", "v", "BOGUS"}, "-ERR syntax error\r\n"},
		{[]string{"GET", "k"}, "$0\r\n\r\n"}, // the failed SET changed nothing
		{[]string{"SET", "k"}, "-ERR wrong number of arguments for 'set' command\r\n"},
		{[]string{"GET"}, "-ERR wrong number of arguments for 'get' command\r\n"},
	}
	db := store.New()
	for _, tt := range tests {
		if got := string(Execute(db, nil, tt.args)); got != tt.want {
			t.Errorf("Execute(%q) = %q, want %q", tt.args, got, tt.want)
		}
	}
}

func TestUnknownCommandIsTruncated(t *testing.T) {
	long := strings.Repeat("x", 300)
	got := unknownCommand([]string{long, long, "never shown"})
	want := "ERR unknown command '" + long[:128] + "', with args beginning with: '" + long[:128] + "' "
	if got != want {
		t.Fatalf("got %q\nwant %q", got, want)
	}
}

// TestStringCommands runs in order against one store. Expected replies are
// what real Redis 7 sends for the same commands.
func TestStringCommands(t *testing.T) {
	const (
		ok        = "+OK\r\n"
		null      = "$-1\r\n"
		syntaxErr = "-ERR syntax error\r\n"
		notInt    = "-ERR value is not an integer or out of range\r\n"
		badExpire = "-ERR invalid expire time in 'set' command\r\n"
	)
	tests := []struct {
		args []string
		want string
	}{
		// SET NX / XX
		{[]string{"SET", "k", "v1", "NX"}, ok},
		{[]string{"SET", "k", "v2", "nx"}, null},
		{[]string{"GET", "k"}, "$2\r\nv1\r\n"},
		{[]string{"SET", "k", "v3", "XX"}, ok},
		{[]string{"GET", "k"}, "$2\r\nv3\r\n"},
		{[]string{"SET", "nokey", "v", "XX"}, null},
		{[]string{"EXISTS", "nokey"}, ":0\r\n"},
		{[]string{"SET", "nx2", "v", "NX", "NX"}, ok}, // repeating a flag is allowed
		{[]string{"SET", "k", "v", "NX", "XX"}, syntaxErr},
		{[]string{"SET", "k", "v", "XX", "NX"}, syntaxErr},
		// SET EX / PX
		{[]string{"SET", "k", "v", "EX"}, syntaxErr},
		{[]string{"SET", "k", "v", "EX", "10", "PX", "100"}, syntaxErr},
		{[]string{"SET", "k", "v", "PX", "100", "EX", "10"}, syntaxErr},
		{[]string{"SET", "k", "v", "EX", "10", "EX", "20"}, ok},
		{[]string{"SET", "k", "v", "ex", "10", "xx"}, ok},
		{[]string{"SET", "k", "v", "EX", "abc"}, notInt},
		{[]string{"SET", "k", "v", "EX", "1.5"}, notInt},
		{[]string{"SET", "k", "v", "EX", "+5"}, notInt},
		{[]string{"SET", "k", "v", "EX", "0"}, badExpire},
		{[]string{"SET", "k", "v", "PX", "-5"}, badExpire},
		{[]string{"SET", "k", "v", "EX", "9223372036854775807"}, badExpire},
		{[]string{"SET", "k", "v", "PX", "9223372036854775807"}, badExpire},
		{[]string{"SET", "k", "v", "EX", "abc", "BOGUS"}, syntaxErr}, // syntax is checked first
		{[]string{"SET", "k", "v", "GET"}, syntaxErr},                // out of scope
		{[]string{"SET", "k", "v", "KEEPTTL"}, syntaxErr},            // out of scope
		// DEL / EXISTS
		{[]string{"SET", "a", "1"}, ok},
		{[]string{"EXISTS", "a", "a", "nokey"}, ":2\r\n"},
		{[]string{"DEL", "a", "nokey", "a"}, ":1\r\n"},
		{[]string{"EXISTS", "a"}, ":0\r\n"},
		{[]string{"DEL"}, "-ERR wrong number of arguments for 'del' command\r\n"},
		{[]string{"EXISTS"}, "-ERR wrong number of arguments for 'exists' command\r\n"},
		// INCR
		{[]string{"INCR", "n"}, ":1\r\n"},
		{[]string{"INCR", "n"}, ":2\r\n"},
		{[]string{"GET", "n"}, "$1\r\n2\r\n"},
		{[]string{"SET", "n", "-1"}, ok},
		{[]string{"INCR", "n"}, ":0\r\n"},
		{[]string{"SET", "n", "-9223372036854775808"}, ok},
		{[]string{"INCR", "n"}, ":-9223372036854775807\r\n"},
		{[]string{"SET", "n", "9223372036854775807"}, ok},
		{[]string{"INCR", "n"}, "-ERR increment or decrement would overflow\r\n"},
		{[]string{"GET", "n"}, "$19\r\n9223372036854775807\r\n"}, // unchanged after the error
		{[]string{"SET", "n", "abc"}, ok},
		{[]string{"INCR", "n"}, notInt},
		{[]string{"SET", "n", " 1"}, ok},
		{[]string{"INCR", "n"}, notInt},
		{[]string{"SET", "n", "01"}, ok},
		{[]string{"INCR", "n"}, notInt},
		{[]string{"SET", "n", "99999999999999999999"}, ok},
		{[]string{"INCR", "n"}, notInt},
		{[]string{"INCR"}, "-ERR wrong number of arguments for 'incr' command\r\n"},
		// KEYS (one match only, since the order of several is not fixed)
		{[]string{"KEYS", "h?llo"}, "*0\r\n"},
		{[]string{"SET", "hello", "1"}, ok},
		{[]string{"SET", "help", "1"}, ok},
		{[]string{"KEYS", "h?llo"}, "*1\r\n$5\r\nhello\r\n"},
		{[]string{"KEYS", "hel[p]"}, "*1\r\n$4\r\nhelp\r\n"},
		{[]string{"KEYS"}, "-ERR wrong number of arguments for 'keys' command\r\n"},
		// Only ASCII letters fold: the Kelvin sign is not a K.
		{[]string{"KEYS", "*"}, "-ERR unknown command 'KEYS', with args beginning with: '*' \r\n"},
	}
	db := store.New()
	for _, tt := range tests {
		if got := string(Execute(db, nil, tt.args)); got != tt.want {
			t.Errorf("Execute(%q) = %q, want %q", tt.args, got, tt.want)
		}
	}
}

// Redis counts bytes (é is 2) and stops at a zero byte, like C's printf.
func TestUnknownCommandCountsBytesLikeRedis(t *testing.T) {
	accents := strings.Repeat("é", 100) // 200 bytes
	got := unknownCommand([]string{"x", accents, "never shown"})
	want := "ERR unknown command 'x', with args beginning with: '" + accents[:128] + "' "
	if got != want {
		t.Fatalf("got %q\nwant %q", got, want)
	}
	got = unknownCommand([]string{"a\x00b", "c\x00d"})
	want = "ERR unknown command 'a', with args beginning with: 'c' "
	if got != want {
		t.Fatalf("got %q\nwant %q", got, want)
	}
}

// TestExpiryCommands runs in order on a fake clock: "advance" moves time
// forward (in ms) before the command, so nothing sleeps. Expected replies
// follow Redis 7's expire.c.
func TestExpiryCommands(t *testing.T) {
	const (
		one        = ":1\r\n"
		zero       = ":0\r\n"
		null       = "$-1\r\n"
		ok         = "+OK\r\n"
		notInt     = "-ERR value is not an integer or out of range\r\n"
		nxConflict = "-ERR NX and XX, GT or LT options at the same time are not compatible\r\n"
		gtltErr    = "-ERR GT and LT options at the same time are not compatible\r\n"
	)
	tests := []struct {
		advance int64
		args    []string
		want    string
	}{
		{0, []string{"TTL", "k"}, ":-2\r\n"},
		{0, []string{"SET", "k", "v"}, ok},
		{0, []string{"TTL", "k"}, ":-1\r\n"},
		{0, []string{"PTTL", "k"}, ":-1\r\n"},
		{0, []string{"EXPIRE", "k", "10"}, one},
		{0, []string{"TTL", "k"}, ":10\r\n"},
		{0, []string{"PTTL", "k"}, ":10000\r\n"},
		// TTL rounds to the nearest second, like Redis: (ms+500)/1000.
		{1500, []string{"PTTL", "k"}, ":8500\r\n"},
		{0, []string{"TTL", "k"}, ":9\r\n"},
		{1, []string{"TTL", "k"}, ":8\r\n"},
		{0, []string{"EXPIRE", "missing", "10"}, zero},
		// NX / XX / GT / LT
		{0, []string{"EXPIRE", "k", "10", "NX"}, zero},
		{0, []string{"EXPIRE", "k", "100", "xx"}, one},
		{0, []string{"EXPIRE", "k", "50", "GT"}, zero},
		{0, []string{"EXPIRE", "k", "200", "GT"}, one},
		{0, []string{"EXPIRE", "k", "300", "LT"}, zero},
		{0, []string{"EXPIRE", "k", "20", "LT"}, one},
		{0, []string{"EXPIRE", "k", "30", "XX", "GT"}, one},
		{0, []string{"TTL", "k"}, ":30\r\n"},
		{0, []string{"SET", "p", "v"}, ok}, // no expiry counts as infinite
		{0, []string{"EXPIRE", "p", "10", "GT"}, zero},
		{0, []string{"EXPIRE", "p", "10", "XX"}, zero},
		{0, []string{"EXPIRE", "p", "10", "LT"}, one},
		{0, []string{"EXPIRE", "p", "10", "NX"}, zero},
		// Errors, in Redis's order: options, then the number, then the range.
		{0, []string{"EXPIRE", "k", "10", "NX", "XX"}, nxConflict},
		{0, []string{"EXPIRE", "k", "10", "NX", "GT"}, nxConflict},
		{0, []string{"EXPIRE", "k", "10", "GT", "LT"}, gtltErr},
		{0, []string{"EXPIRE", "k", "10", "FOO"}, "-ERR Unsupported option FOO\r\n"},
		{0, []string{"EXPIRE", "k", "abc", "FOO"}, "-ERR Unsupported option FOO\r\n"},
		{0, []string{"EXPIRE", "k", "abc"}, notInt},
		{0, []string{"EXPIRE", "k", "9223372036854775807"}, "-ERR invalid expire time in 'expire' command\r\n"},
		{0, []string{"PEXPIRE", "k", "9223372036854775807"}, "-ERR invalid expire time in 'pexpire' command\r\n"},
		{0, []string{"EXPIRE"}, "-ERR wrong number of arguments for 'expire' command\r\n"},
		{0, []string{"TTL"}, "-ERR wrong number of arguments for 'ttl' command\r\n"},
		{0, []string{"TTL", "k"}, ":30\r\n"}, // none of the errors changed it
		// PEXPIRE, and a time that is already due deletes the key.
		{0, []string{"PEXPIRE", "k", "1500"}, one},
		{0, []string{"PTTL", "k"}, ":1500\r\n"},
		{0, []string{"EXPIRE", "k", "0"}, one},
		{0, []string{"EXISTS", "k"}, zero},
		{0, []string{"SET", "k", "v"}, ok},
		{0, []string{"EXPIRE", "k", "-5"}, one},
		{0, []string{"GET", "k"}, null},
		// SET EX/PX use the same clock; INCR keeps the expiry; plain SET clears it.
		{0, []string{"SET", "n", "1", "PX", "100"}, ok},
		{0, []string{"INCR", "n"}, ":2\r\n"},
		{0, []string{"PTTL", "n"}, ":100\r\n"},
		{100, []string{"GET", "n"}, "$1\r\n2\r\n"}, // still alive at exactly its expiry time
		{1, []string{"GET", "n"}, null},
		{0, []string{"SET", "e", "v", "EX", "5"}, ok},
		{0, []string{"SET", "e", "v"}, ok},
		{0, []string{"TTL", "e"}, ":-1\r\n"},
		// Absolute times (the clock is now 1,001,602 ms): SET EXAT/PXAT,
		// EXPIREAT/PEXPIREAT. The AOF logs expiries in these forms.
		{0, []string{"SET", "a", "v", "PXAT", "1005000"}, ok},
		{0, []string{"PTTL", "a"}, ":3398\r\n"},
		{0, []string{"SET", "a", "v", "exat", "1002"}, ok},
		{0, []string{"PTTL", "a"}, ":398\r\n"},
		{0, []string{"SET", "a", "v", "EXAT", "10", "PXAT", "20"}, "-ERR syntax error\r\n"},
		{0, []string{"SET", "a", "v", "EX", "10", "PXAT", "20"}, "-ERR syntax error\r\n"},
		{0, []string{"SET", "a", "v", "PXAT", "0"}, "-ERR invalid expire time in 'set' command\r\n"},
		{0, []string{"SET", "a", "v", "EXAT", "9223372036854775807"}, "-ERR invalid expire time in 'set' command\r\n"},
		{0, []string{"SET", "a", "v", "PXAT", "1000"}, ok}, // already past
		{0, []string{"GET", "a"}, null},
		{0, []string{"SET", "b", "v"}, ok},
		{0, []string{"PEXPIREAT", "b", "1003602"}, one},
		{0, []string{"PTTL", "b"}, ":2000\r\n"},
		{0, []string{"EXPIREAT", "b", "1004", "GT"}, one},
		{0, []string{"PTTL", "b"}, ":2398\r\n"},
		{0, []string{"EXPIREAT", "b", "1"}, one}, // in the past: deleted
		{0, []string{"EXISTS", "b"}, zero},
		{0, []string{"EXPIREAT", "b", "9223372036854775807"}, "-ERR invalid expire time in 'expireat' command\r\n"},
		{0, []string{"PEXPIREAT", "b", "9223372036854775807"}, zero}, // valid time, missing key
	}
	var now atomic.Int64
	now.Store(1_000_000)
	db := store.NewWithClock(now.Load)
	for _, tt := range tests {
		now.Add(tt.advance)
		if got := string(Execute(db, nil, tt.args)); got != tt.want {
			t.Errorf("Execute(%q) = %q, want %q", tt.args, got, tt.want)
		}
	}
}
