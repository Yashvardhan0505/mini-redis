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
	// EXPIRE and TTL count seconds; PEXPIRE and PTTL count milliseconds.
	// EXPIREAT and PEXPIREAT take a Unix time; the AOF logs expiries with PEXPIREAT.
	"expire":    {-3, expire(1000, false)},
	"pexpire":   {-3, expire(1, false)},
	"expireat":  {-3, expire(1000, true)},
	"pexpireat": {-3, expire(1, true)},
	"ttl":       {2, ttl(1000)},
	"pttl":      {2, ttl(1)},
	// Lists.
	"lpush":  {-3, push(true)},
	"rpush":  {-3, push(false)},
	"lpop":   {-2, pop(true)},
	"rpop":   {-2, pop(false)},
	"lrange": {4, lrange},
	"llen":   {2, llen},
	"type":   {2, typ},
}

// Execute runs one command against db and appends its reply to out.
// args[0] is the command name, matched case-insensitively like Redis.
func Execute(db *store.Store, out []byte, args []string) []byte {
	// Lowercase the name into a stack buffer: a map lookup with
	// string(bytes) does not allocate, and this runs for every command.
	var buf [16]byte // longer than any command name we know
	name := args[0]
	if len(name) > len(buf) {
		return resp.AppendError(out, unknownCommand(args))
	}
	lower := buf[:copy(buf[:], name)]
	for i, c := range lower {
		if 'A' <= c && c <= 'Z' {
			lower[i] = c + 'a' - 'A'
		}
	}
	cmd, ok := table[string(lower)]
	if !ok {
		return resp.AppendError(out, unknownCommand(args))
	}
	if (cmd.arity > 0 && len(args) != cmd.arity) || len(args) < -cmd.arity {
		return resp.AppendError(out, fmt.Sprintf("ERR wrong number of arguments for '%s' command", lower))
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
	v, ok, err := db.Get(args[1])
	if err != nil {
		return resp.AppendError(out, err.Error())
	}
	if !ok {
		return resp.AppendNull(out)
	}
	return resp.AppendBulk(out, v)
}

// set handles SET key value [NX|XX] [EX seconds|PX ms|EXAT unix-s|PXAT unix-ms].
// The AOF logs expiring SETs with PXAT. Redis's other options (GET, KEEPTTL)
// are out of scope and get "syntax error". The checks run in Redis's order, so
// errors match exactly.
func set(db *store.Store, out []byte, args []string) []byte {
	var opt store.SetOptions
	var expOpt, ttl string // expOpt is "ex", "px", "exat", "pxat" or "" for none
	for i := 3; i < len(args); i++ {
		hasNext := i+1 < len(args)
		switch o := asciiLower(args[i]); {
		case o == "nx" && !opt.XX:
			opt.NX = true
		case o == "xx" && !opt.NX:
			opt.XX = true
		case (o == "ex" || o == "px" || o == "exat" || o == "pxat") && (expOpt == "" || expOpt == o) && hasNext:
			expOpt, ttl = o, args[i+1]
			i++
		default:
			return resp.AppendError(out, "ERR syntax error")
		}
	}
	if expOpt != "" {
		n, ok := resp.ParseInt(ttl)
		if !ok {
			return resp.AppendError(out, errNotInt.Error())
		}
		unit := int64(1000)
		if expOpt[0] == 'p' {
			unit = 1
		}
		badTime := "ERR invalid expire time in 'set' command"
		if n <= 0 || n > math.MaxInt64/unit {
			return resp.AppendError(out, badTime)
		}
		opt.ExpireAt = n * unit
		if expOpt == "ex" || expOpt == "px" { // relative to now
			now := db.Now()
			if opt.ExpireAt > math.MaxInt64-now {
				return resp.AppendError(out, badTime)
			}
			opt.ExpireAt += now
		}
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
	return appendBulks(out, db.Keys(match))
}

// expire builds EXPIRE (unit 1000) and PEXPIRE (unit 1), and with absolute
// set EXPIREAT and PEXPIREAT, which take a Unix time instead of a duration:
// key time [NX|XX|GT|LT]. Checks run in Redis's order (expire.c), so the same
// bad input gets the same error. A time in the past deletes the key.
func expire(unit int64, absolute bool) func(*store.Store, []byte, []string) []byte {
	return func(db *store.Store, out []byte, args []string) []byte {
		var nx, xx, gt, lt bool
		for _, a := range args[3:] {
			switch asciiLower(a) {
			case "nx":
				nx = true
			case "xx":
				xx = true
			case "gt":
				gt = true
			case "lt":
				lt = true
			default:
				return resp.AppendError(out, "ERR Unsupported option "+cString(a, len(a)))
			}
		}
		if nx && (xx || gt || lt) {
			return resp.AppendError(out, "ERR NX and XX, GT or LT options at the same time are not compatible")
		}
		if gt && lt {
			return resp.AppendError(out, "ERR GT and LT options at the same time are not compatible")
		}
		when, ok := resp.ParseInt(args[2])
		if !ok {
			return resp.AppendError(out, errNotInt.Error())
		}
		badTime := "ERR invalid expire time in '" + asciiLower(args[0]) + "' command"
		if when > math.MaxInt64/unit || when < math.MinInt64/unit {
			return resp.AppendError(out, badTime)
		}
		when *= unit
		now := db.Now()
		if !absolute {
			if when > math.MaxInt64-now {
				return resp.AppendError(out, badTime)
			}
			when += now
		}

		set := db.Expire(args[1], when, now, func(current int64, hasTTL bool) bool {
			// No expiry counts as "infinite": GT always fails, LT always passes.
			return !(nx && hasTTL) && !(xx && !hasTTL) &&
				!(gt && (!hasTTL || when <= current)) && !(lt && hasTTL && when >= current)
		})
		if set {
			return resp.AppendInt(out, 1)
		}
		return resp.AppendInt(out, 0)
	}
}

// ttl builds TTL (unit 1000, rounded to the nearest second like Redis) and PTTL
// (unit 1). -2 means no such key, -1 means no expiry.
func ttl(unit int64) func(*store.Store, []byte, []string) []byte {
	return func(db *store.Store, out []byte, args []string) []byte {
		ms := db.TTL(args[1])
		if ms < 0 {
			return resp.AppendInt(out, ms)
		}
		return resp.AppendInt(out, (ms+unit/2)/unit)
	}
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
