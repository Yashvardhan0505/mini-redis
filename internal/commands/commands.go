// Package commands runs Redis commands and appends their RESP replies.
package commands

import (
	"errors"
	"fmt"
	"math"
	"strconv"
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
	"ping":   {-1, ping},
	"echo":   {2, echo},
	"get":    {2, get},
	"set":    {-3, set},
	"del":    {-2, del},
	"exists": {-2, exists},
	"incr":   {2, incr},
	"keys":   {2, keys},
}

// Execute runs one command against db and appends its reply to out.
// args[0] is the command name, matched case-insensitively like Redis.
func Execute(db *store.Store, out []byte, args []string) []byte {
	name := asciiLower(args[0])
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

// set handles SET key value [NX|XX] [EX seconds|PX milliseconds].
// Redis's other options (GET, EXAT, PXAT, KEEPTTL) are out of scope and get
// "syntax error". The checks run in Redis's order, so errors match exactly.
func set(db *store.Store, out []byte, args []string) []byte {
	var opt store.SetOptions
	var unit int64 // 1000 for EX, 1 for PX, 0 for no expiry
	var ttl string
	for i := 3; i < len(args); i++ {
		hasNext := i+1 < len(args)
		switch o := asciiLower(args[i]); {
		case o == "nx" && !opt.XX:
			opt.NX = true
		case o == "xx" && !opt.NX:
			opt.XX = true
		case o == "ex" && unit != 1 && hasNext:
			unit, ttl = 1000, args[i+1]
			i++
		case o == "px" && unit != 1000 && hasNext:
			unit, ttl = 1, args[i+1]
			i++
		default:
			return resp.AppendError(out, "ERR syntax error")
		}
	}
	if unit != 0 {
		n, ok := resp.ParseInt(ttl)
		if !ok {
			return resp.AppendError(out, errNotInt.Error())
		}
		now := store.NowMs()
		if n <= 0 || n > math.MaxInt64/unit || n*unit > math.MaxInt64-now {
			return resp.AppendError(out, "ERR invalid expire time in 'set' command")
		}
		opt.ExpireAt = now + n*unit
	}
	if !db.Set(args[1], args[2], opt) {
		return resp.AppendNull(out) // NX or XX condition not met
	}
	return resp.AppendSimple(out, "OK")
}

func del(db *store.Store, out []byte, args []string) []byte {
	return resp.AppendInt(out, int64(db.Del(args[1:]...)))
}

func exists(db *store.Store, out []byte, args []string) []byte {
	return resp.AppendInt(out, int64(db.Exists(args[1:]...)))
}

var (
	errNotInt   = errors.New("ERR value is not an integer or out of range")
	errOverflow = errors.New("ERR increment or decrement would overflow")
)

// incr adds 1 inside one store call, so concurrent INCRs never lose a count.
func incr(db *store.Store, out []byte, args []string) []byte {
	var n int64
	err := db.Update(args[1], func(old string, exists bool) (string, error) {
		n = 1
		if exists {
			v, ok := resp.ParseInt(old)
			if !ok {
				return "", errNotInt
			}
			if v == math.MaxInt64 {
				return "", errOverflow
			}
			n = v + 1
		}
		return strconv.FormatInt(n, 10), nil
	})
	if err != nil {
		return resp.AppendError(out, err.Error())
	}
	return resp.AppendInt(out, n)
}

func keys(db *store.Store, out []byte, args []string) []byte {
	pattern := args[1]
	match := func(k string) bool { return globMatch(pattern, k) }
	if pattern == "*" { // Redis's shortcut; also lists the empty key "", which the matcher would not
		match = func(string) bool { return true }
	}
	ks := db.Keys(match)
	out = resp.AppendArray(out, len(ks))
	for _, k := range ks {
		out = resp.AppendBulk(out, k)
	}
	return out
}

// asciiLower lowercases A-Z only, like Redis's strcasecmp. strings.ToLower
// would also turn the Kelvin sign "K" (U+212A) into 'k' and run KEYS for "KEYS".
func asciiLower(s string) string {
	b := []byte(s)
	for i, c := range b {
		if 'A' <= c && c <= 'Z' {
			b[i] = c + 'a' - 'A'
		}
	}
	return string(b)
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
