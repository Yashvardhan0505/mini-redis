package commands

import (
	"strings"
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
