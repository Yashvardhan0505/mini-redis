// Package commands runs Redis commands and appends their RESP replies.
package commands

import (
	"fmt"
	"strings"

	"github.com/Yashvardhan0505/mini-redis/internal/resp"
	"github.com/Yashvardhan0505/mini-redis/internal/store"
)

type command struct {
	// arity follows Redis: n > 0 means exactly n args (name included),
	// n < 0 means at least -n.
	arity int
	run   func(db *store.Store, out []byte, args []string) []byte
}

var table = map[string]command{
	"ping": {-1, ping},
	"echo": {2, echo},
	"get":  {2, get},
	"set":  {-3, set},
}

// Execute runs one command against db and appends its reply to out.
// args[0] is the command name, matched case-insensitively like Redis.
func Execute(db *store.Store, out []byte, args []string) []byte {
	name := strings.ToLower(args[0])
	cmd, ok := table[name]
	if !ok {
		return resp.AppendError(out, unknownCommand(args))
	}
	if (cmd.arity > 0 && len(args) != cmd.arity) || len(args) < -cmd.arity {
		return resp.AppendError(out, fmt.Sprintf("ERR wrong number of arguments for '%s' command", name))
	}
	return cmd.run(db, out, args)
}

func ping(_ *store.Store, out []byte, args []string) []byte {
	switch len(args) {
	case 1:
		return resp.AppendSimple(out, "PONG")
	case 2:
		return resp.AppendBulk(out, args[1])
	default:
		return resp.AppendError(out, "ERR wrong number of arguments for 'ping' command")
	}
}

func echo(_ *store.Store, out []byte, args []string) []byte {
	return resp.AppendBulk(out, args[1])
}

func get(db *store.Store, out []byte, args []string) []byte {
	v, ok := db.Get(args[1])
	if !ok {
		return resp.AppendNull(out)
	}
	return resp.AppendBulk(out, v)
}

// set handles plain SET key value; the EX/PX/NX/XX options come in step 4.
func set(db *store.Store, out []byte, args []string) []byte {
	if len(args) > 3 {
		return resp.AppendError(out, "ERR syntax error")
	}
	db.Set(args[1], args[2])
	return resp.AppendSimple(out, "OK")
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
