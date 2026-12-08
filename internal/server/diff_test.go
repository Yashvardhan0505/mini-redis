package server

import (
	"bufio"
	"fmt"
	"io"
	"math/rand/v2"
	"net"
	"os"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/Yashvardhan0505/mini-redis/internal/resp"
	"github.com/Yashvardhan0505/mini-redis/internal/store"
)

// TestMatchesRealRedis is step 8's proof. It sends the same random commands
// to this server and to a real Redis and compares every reply byte for byte.
// It needs a Redis to compare with, so it is skipped unless one is given:
//
//	MINI_REDIS_DIFF_ADDR=127.0.0.1:6379 go test -run MatchesRealRedis ./internal/server
//
// CI runs it against Redis 7.4. It only touches keys under a prefix unique to
// the run and deletes them at the end, so any Redis is safe to use. Each run
// uses a new random seed, printed on failure; MINI_REDIS_DIFF_SEED replays
// one and MINI_REDIS_DIFF_N changes the number of commands (default 10,000).
func TestMatchesRealRedis(t *testing.T) {
	addr := os.Getenv("MINI_REDIS_DIFF_ADDR")
	if addr == "" {
		t.Skip("set MINI_REDIS_DIFF_ADDR to a real Redis to compare with")
	}
	n := envInt(t, "MINI_REDIS_DIFF_N", 10_000)
	seed := uint64(envInt(t, "MINI_REDIS_DIFF_SEED", int(time.Now().UnixNano()&(1<<62-1))))

	theirs := dialRaw(t, addr)
	// Other Redis versions differ from 7.4 here and there by design, so say
	// which one this run compared against. (INFO goes to the real Redis only.)
	version := "unknown"
	for line := range strings.SplitSeq(theirs.do(t, []string{"INFO", "server"}).raw, "\r\n") {
		if v, ok := strings.CutPrefix(line, "redis_version:"); ok {
			version = v
		}
	}
	t.Logf("comparing with Redis %s at %s", version, addr)
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	go Serve(ln, store.New(), nil)
	ours := dialRaw(t, ln.Addr().String())

	g := &gen{r: rand.New(rand.NewPCG(seed, 0)), prefix: "diff" + strconv.FormatUint(seed, 10) + ":"}
	defer theirs.do(t, append([]string{"DEL"}, g.allKeys()...)) // leave the real Redis as it was

	var history [][]string
	mismatches := 0
	kinds := map[byte]int{} // replies by RESP type, to show what the run covered
	check := func(i int, args []string) {
		history = append(history, args)
		want, got := theirs.do(t, args), ours.do(t, args)
		kinds[want.raw[0]]++
		if sameReply(args, got, want) {
			return
		}
		var recent strings.Builder
		for _, h := range history[max(0, len(history)-15):] {
			fmt.Fprintf(&recent, "\n  %q", h)
		}
		msg := fmt.Sprintf("mismatch at command %d (seed %d):\n  %q\nreal Redis: %q\nmini-redis: %q\nlast commands:%s",
			i, seed, args, want.raw, got.raw, recent.String())
		// Two error replies changed nothing on either side, so keep going and
		// report more than one difference per run. Anything else means the
		// keyspaces may now differ, and later replies would only echo that.
		mismatches++
		if want.raw[0] == '-' && got.raw[0] == '-' && mismatches < 20 {
			t.Error(msg)
			return
		}
		t.Fatal(msg)
	}
	for i := range n {
		check(i, g.command())
	}
	// Finally compare every key's full state.
	for _, k := range g.allKeys() {
		for _, args := range [][]string{{"TYPE", k}, {"PTTL", k}, {"LRANGE", k, "0", "-1"}, {"GET", k}} {
			check(n, args)
		}
	}
	if mismatches == 0 {
		t.Logf("%d random commands, every reply identical to real Redis (seed %d)", n, seed)
	}
	t.Logf("replies: %d simple, %d errors, %d integers, %d bulk strings, %d arrays",
		kinds['+'], kinds['-'], kinds[':'], kinds['$'], kinds['*'])
}

func envInt(t *testing.T, name string, def int) int {
	s := os.Getenv(name)
	if s == "" {
		return def
	}
	v, err := strconv.Atoi(s)
	if err != nil {
		t.Fatalf("%s: %v", name, err)
	}
	return v
}

// sameReply compares raw replies, except where two correct servers may
// differ: KEYS has no set order, and TTL/PTTL count down while the commands
// travel, so they may be a little apart.
func sameReply(args []string, a, b reply) bool {
	if a.raw == b.raw {
		return true
	}
	switch strings.ToLower(args[0]) {
	case "keys":
		return a.items != nil && b.items != nil && slices.Equal(slices.Sorted(slices.Values(a.items)), slices.Sorted(slices.Values(b.items)))
	case "ttl", "pttl":
		x, okA := intReply(a.raw)
		y, okB := intReply(b.raw)
		tolerance := int64(1) // TTL rounds to seconds, so it can tip over by one
		if strings.ToLower(args[0]) == "pttl" {
			tolerance = 250
		}
		return okA && okB && x >= 0 && y >= 0 && max(x-y, y-x) <= tolerance
	}
	return false
}

func intReply(raw string) (int64, bool) {
	if !strings.HasPrefix(raw, ":") {
		return 0, false
	}
	n, err := strconv.ParseInt(strings.TrimSpace(raw[1:]), 10, 64)
	return n, err == nil
}

// rawConn sends commands and reads whole RESP replies without interpreting them.
type rawConn struct {
	conn net.Conn
	r    *bufio.Reader
}

type reply struct {
	raw   string
	items []string // the raw elements, if the reply is an array
}

func dialRaw(t *testing.T, addr string) *rawConn {
	t.Helper()
	conn, err := net.DialTimeout("tcp", addr, 5*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { conn.Close() })
	return &rawConn{conn, bufio.NewReader(conn)}
}

func (c *rawConn) do(t *testing.T, args []string) reply {
	t.Helper()
	cmd := resp.AppendArray(nil, len(args))
	for _, a := range args {
		cmd = resp.AppendBulk(cmd, a)
	}
	c.conn.SetDeadline(time.Now().Add(10 * time.Second))
	if _, err := c.conn.Write(cmd); err != nil {
		t.Fatalf("%q: %v", args, err)
	}
	rep, err := readReply(c.r)
	if err != nil {
		t.Fatalf("%q: reading the reply: %v", args, err)
	}
	return rep
}

func readReply(r *bufio.Reader) (reply, error) {
	line, err := r.ReadString('\n')
	if err != nil {
		return reply{}, err
	}
	if len(line) < 3 {
		return reply{}, fmt.Errorf("bad reply line %q", line)
	}
	n, _ := strconv.Atoi(strings.TrimSpace(line[1:]))
	switch line[0] {
	case '$':
		if n < 0 {
			return reply{raw: line}, nil
		}
		body := make([]byte, n+2)
		if _, err := io.ReadFull(r, body); err != nil {
			return reply{}, err
		}
		return reply{raw: line + string(body)}, nil
	case '*':
		if n < 0 {
			return reply{raw: line}, nil
		}
		rep := reply{raw: line, items: []string{}}
		for range n {
			item, err := readReply(r)
			if err != nil {
				return reply{}, err
			}
			rep.raw += item.raw
			rep.items = append(rep.items, item.raw)
		}
		return rep, nil
	}
	return reply{raw: line}, nil // +simple, -error, :integer
}

// gen makes random commands over a few keys, so keys collide, change type
// and hit WRONGTYPE. Times are either far away (relative TTLs of 1,000+
// seconds, absolute times decades ahead) or already past, so no key expires
// during the run: the two servers' clocks are a little apart, and a key
// expiring mid-run could show up on one side only.
type gen struct {
	r      *rand.Rand
	prefix string
}

var (
	keyNames = []string{"a", "b", "c", "n", "l1", "l2", "x:y", "[k]"}
	// chaosWords are chaos's arguments. They are prefixed too, because any
	// argument may be used as a key (DEL x): an unprefixed one could delete
	// a real key of whoever owns the Redis being compared with.
	chaosWords = []string{"", "x", "NX", "abc", "-1", "0", "\x00z"}
)

// allKeys is every key the run can create, so the cleanup can remove them.
func (g *gen) allKeys() []string {
	var ks []string
	for _, k := range slices.Concat(keyNames, chaosWords) {
		ks = append(ks, g.prefix+k)
	}
	return ks
}

func (g *gen) pick(xs ...string) string { return xs[g.r.IntN(len(xs))] }
func (g *gen) key() string              { return g.prefix + keyNames[g.r.IntN(len(keyNames))] }

func (g *gen) value() string {
	return g.pick("", "v", "hello world", "0", "1", "-1", "41", "99",
		"9223372036854775806", "9223372036854775807", "-9223372036854775808",
		"99999999999999999999", "abc", " 1", "01", "1.5", "+1", "-0",
		"\x00bin\r\n", strings.Repeat("x", 300))
}

// number is a count or index: mostly small, sometimes extreme or not a number.
func (g *gen) number() string {
	if g.r.IntN(8) == 0 {
		return g.pick("abc", "", "1.5", "9223372036854775807", "-9223372036854775808", "99999999999999999999", "+3", "03")
	}
	return strconv.Itoa(g.r.IntN(14) - 6)
}

// relSeconds and relMillis are durations: far ahead, or zero/negative/invalid.
func (g *gen) relSeconds() string {
	if g.r.IntN(5) == 0 {
		return g.pick("0", "-1", "-100", "abc", "1.5", "9223372036854775807", "-9223372036854775808", "9223372036854775")
	}
	return strconv.Itoa(1000 + g.r.IntN(1_000_000_000))
}

func (g *gen) relMillis() string {
	if g.r.IntN(5) == 0 {
		return g.pick("0", "-1", "abc", "9223372036854775807", "-9223372036854775808")
	}
	return strconv.Itoa(1_000_000 + g.r.IntN(1_000_000_000_000))
}

// absSeconds and absMillis are Unix times: decades ahead or long past.
func (g *gen) absSeconds() string {
	if g.r.IntN(3) == 0 {
		return g.pick("0", "1", "-1", "1000000", "abc", "9223372036854775807")
	}
	return strconv.Itoa(4_000_000_000 + g.r.IntN(1_000_000_000))
}

func (g *gen) absMillis() string {
	if g.r.IntN(3) == 0 {
		return g.pick("0", "1", "-1", "1000000000", "abc", "9223372036854775807")
	}
	return strconv.Itoa(4_000_000_000_000 + g.r.IntN(1_000_000_000_000))
}

// mixCase randomly changes the case of a command name or option.
func (g *gen) mixCase(s string) string {
	b := []byte(s)
	for i, c := range b {
		if g.r.IntN(2) == 0 {
			b[i] = byte(strings.ToUpper(string(c))[0])
		} else {
			b[i] = byte(strings.ToLower(string(c))[0])
		}
	}
	return string(b)
}

func (g *gen) command() []string {
	if g.r.IntN(20) == 0 {
		return g.chaos()
	}
	var args []string
	switch g.r.IntN(22) {
	case 0:
		args = []string{"PING"}
		if g.r.IntN(2) == 0 {
			args = append(args, g.value())
		}
	case 1:
		args = []string{"ECHO", g.value()}
	case 2, 3:
		args = []string{"GET", g.key()}
	case 4, 5, 6:
		args = []string{"SET", g.key(), g.value()}
		for range g.r.IntN(3) {
			switch g.r.IntN(7) {
			case 0:
				args = append(args, g.pick("NX", "XX"))
			case 1:
				args = append(args, "EX", g.relSeconds())
			case 2:
				args = append(args, "PX", g.relMillis())
			case 3:
				args = append(args, "EXAT", g.absSeconds())
			case 4:
				args = append(args, "PXAT", g.absMillis())
			case 5:
				args = append(args, g.pick("EX", "PX", "FOO")) // missing value or unknown
			case 6:
				args = append(args, g.pick("NX", "XX", "EX"), g.pick("EX", "NX"))
			}
		}
	case 7:
		args = []string{"DEL"}
		for range 1 + g.r.IntN(3) {
			args = append(args, g.key())
		}
	case 8:
		args = []string{"EXISTS"}
		for range 1 + g.r.IntN(3) {
			args = append(args, g.key())
		}
	case 9, 10:
		args = []string{"INCR", g.key()}
	case 11:
		args = []string{"KEYS", g.prefix + g.pick("*", "?", "[ab]", "n*", "[^a]", "l?", "x:*", "\\[k]", "[[]k]", "*:*", "[a-c]", "nomatch")}
	case 12:
		cmd, t := "EXPIRE", g.relSeconds()
		switch g.r.IntN(4) {
		case 1:
			cmd, t = "PEXPIRE", g.relMillis()
		case 2:
			cmd, t = "EXPIREAT", g.absSeconds()
		case 3:
			cmd, t = "PEXPIREAT", g.absMillis()
		}
		args = []string{cmd, g.key(), t}
		for range g.r.IntN(3) {
			args = append(args, g.pick("NX", "XX", "GT", "LT", "FOO"))
		}
	case 13:
		args = []string{g.pick("TTL", "PTTL"), g.key()}
	case 14, 15:
		args = []string{g.pick("LPUSH", "RPUSH"), g.key()}
		for range 1 + g.r.IntN(4) {
			args = append(args, g.value())
		}
	case 16, 17:
		args = []string{g.pick("LPOP", "RPOP"), g.key()}
		if g.r.IntN(2) == 0 {
			args = append(args, g.number())
		}
	case 18, 19:
		args = []string{"LRANGE", g.key(), g.number(), g.number()}
	case 20:
		args = []string{"LLEN", g.key()}
	case 21:
		args = []string{"TYPE", g.key()}
	}
	args[0] = g.mixCase(args[0])
	return args
}

// chaos is a known command with the wrong number of arguments, or an unknown
// command. Its arguments all start with the run's prefix, so none is a small
// positive number (it cannot set a TTL that runs out during the run) and none
// names a key outside the run.
func (g *gen) chaos() []string {
	name := g.pick("ping", "echo", "get", "set", "del", "exists", "incr", "keys", "expire", "pexpire",
		"expireat", "pexpireat", "ttl", "pttl", "lpush", "rpush", "lpop", "rpop", "lrange", "llen", "type",
		"nosuch", "") // the last two are unknown commands
	args := []string{g.mixCase(name)}
	for range g.r.IntN(5) {
		if g.r.IntN(2) == 0 {
			args = append(args, g.key())
		} else {
			args = append(args, g.prefix+chaosWords[g.r.IntN(len(chaosWords))])
		}
	}
	return args
}
