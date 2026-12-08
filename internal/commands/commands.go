// Package commands runs Redis commands and appends their RESP replies.
package commands

import (
	"fmt"
	"strings"

	"github.com/Yashvardhan0505/mini-redis/internal/resp"
)

type command struct {
	// arity follows Redis: n > 0 means exactly n args (name included),
	// n < 0 means at least -n.
	arity int
	run   func(out []byte, args []string) []byte
}

var table = map[string]command{
	"ping": {-1, ping},
	"echo": {2, echo},
}

// Execute runs one command and appends its reply to out.
// args[0] is the command name, matched case-insensitively like Redis.
func Execute(out []byte, args []string) []byte {
	name := strings.ToLower(args[0])
	cmd, ok := table[name]
	if !ok {
		return resp.AppendError(out, unknownCommand(args))
	}
	if (cmd.arity > 0 && len(args) != cmd.arity) || len(args) < -cmd.arity {
		return resp.AppendError(out, fmt.Sprintf("ERR wrong number of arguments for '%s' command", name))
	}
	return cmd.run(out, args)
}

func ping(out []byte, args []string) []byte {
	switch len(args) {
	case 1:
		return resp.AppendSimple(out, "PONG")
	case 2:
		return resp.AppendBulk(out, args[1])
	default:
		return resp.AppendError(out, "ERR wrong number of arguments for 'ping' command")
	}
}

func echo(out []byte, args []string) []byte {
	return resp.AppendBulk(out, args[1])
}

// unknownCommand builds Redis's exact message, which shows at most ~128
// bytes of the name and of the arguments.
func unknownCommand(args []string) string {
	var shown strings.Builder
	for _, a := range args[1:] {
		if shown.Len() >= 128 {
			break
		}
		fmt.Fprintf(&shown, "'%s' ", cString(a, 128-shown.Len()))
	}
	return fmt.Sprintf("ERR unknown command '%s', with args beginning with: %s", cString(args[0], 128), shown.String())
}

// cString mimics C's printf("%.*s", n, s), which Redis uses: it stops at the
// first zero byte and counts bytes, not characters (Go's %.*s counts characters).
func cString(s string, n int) string {
	s, _, _ = strings.Cut(s, "\x00")
	return s[:min(len(s), n)]
}
