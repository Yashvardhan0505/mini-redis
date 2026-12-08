package commands

import (
	"github.com/Yashvardhan0505/mini-redis/internal/resp"
	"github.com/Yashvardhan0505/mini-redis/internal/store"
)

// List commands follow Redis 7's t_list.c, including the order of its
// checks, so the same bad input gets the same error.

// push builds LPUSH (left) and RPUSH: key element [element ...].
func push(left bool) func(*store.Store, []byte, []string) []byte {
	return func(db *store.Store, out []byte, args []string) []byte {
		n, err := db.Push(args[1], left, args[2:]...)
		if err != nil {
			return resp.AppendError(out, err.Error())
		}
		return resp.AppendInt(out, int64(n))
	}
}

// pop builds LPOP (left) and RPOP: key [count]. Without a count the reply is
// one item or nil; with one it is an array (nil array if the key is missing).
func pop(left bool) func(*store.Store, []byte, []string) []byte {
	return func(db *store.Store, out []byte, args []string) []byte {
		if len(args) > 3 {
			return resp.AppendError(out, "ERR wrong number of arguments for '"+asciiLower(args[0])+"' command")
		}
		count := int64(1)
		hasCount := len(args) == 3
		if hasCount {
			// Redis gives one message for a negative count and for one that is
			// not a number at all (its parser reports the caller's message).
			var ok bool
			if count, ok = resp.ParseInt(args[2]); !ok || count < 0 {
				return resp.AppendError(out, "ERR value is out of range, must be positive")
			}
		}
		items, exists, err := db.Pop(args[1], left, int(count))
		switch {
		case err != nil:
			return resp.AppendError(out, err.Error())
		case !exists && hasCount:
			return resp.AppendArray(out, -1)
		case !exists:
			return resp.AppendNull(out)
		case !hasCount:
			return resp.AppendBulk(out, items[0])
		}
		return appendBulks(out, items) // LPOP k 0 on a list: empty array
	}
}

// lrange handles LRANGE key start stop.
func lrange(db *store.Store, out []byte, args []string) []byte {
	start, ok1 := resp.ParseInt(args[2])
	stop, ok2 := resp.ParseInt(args[3])
	if !ok1 || !ok2 {
		return resp.AppendError(out, errNotInt.Error())
	}
	items, err := db.Range(args[1], start, stop)
	if err != nil {
		return resp.AppendError(out, err.Error())
	}
	return appendBulks(out, items)
}

func llen(db *store.Store, out []byte, args []string) []byte {
	n, err := db.Len(args[1])
	if err != nil {
		return resp.AppendError(out, err.Error())
	}
	return resp.AppendInt(out, int64(n))
}

// typ handles TYPE key ("type" is a Go keyword).
func typ(db *store.Store, out []byte, args []string) []byte {
	return resp.AppendSimple(out, db.Type(args[1]))
}

func appendBulks(out []byte, items []string) []byte {
	out = resp.AppendArray(out, len(items))
	for _, it := range items {
		out = resp.AppendBulk(out, it)
	}
	return out
}
