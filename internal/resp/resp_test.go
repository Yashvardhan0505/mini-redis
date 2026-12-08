package resp

import (
	"reflect"
	"strconv"
	"strings"
	"testing"
)

func TestParseCommand(t *testing.T) {
	tests := []struct {
		name string
		in   string
		args []string
		n    int
	}{
		{"ping", "*1\r\n$4\r\nPING\r\n", []string{"PING"}, 14},
		{"set", "*3\r\n$3\r\nSET\r\n$1\r\nk\r\n$5\r\nhello\r\n", []string{"SET", "k", "hello"}, 31},
		{"binary data with CRLF inside", "*2\r\n$4\r\nECHO\r\n$4\r\na\r\nb\r\n", []string{"ECHO", "a\r\nb"}, 24},
		{"empty bulk", "*2\r\n$4\r\nECHO\r\n$0\r\n\r\n", []string{"ECHO", ""}, 20},
		{"empty array is skipped", "*0\r\n", nil, 4},
		{"null array is skipped", "*-1\r\n", nil, 5},
		{"stops after first pipelined command", "*1\r\n$4\r\nPING\r\n*1\r\n$4\r\nPING\r\n", []string{"PING"}, 14},
		{"empty buffer", "", nil, 0},
		{"huge count waits instead of allocating", "*1000000000\r\n$4\r\nPING\r\n", nil, 0},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			args, n, err := ParseCommand([]byte(tt.in))
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if !reflect.DeepEqual(args, tt.args) || n != tt.n {
				t.Fatalf("got %q, %d; want %q, %d", args, n, tt.args, tt.n)
			}
		})
	}
}

func TestParseCommandPartialReads(t *testing.T) {
	full := "*3\r\n$3\r\nSET\r\n$3\r\nkey\r\n$5\r\nvalue\r\n"
	for i := range len(full) {
		args, n, err := ParseCommand([]byte(full[:i]))
		if args != nil || n != 0 || err != nil {
			t.Fatalf("prefix %q: got %q, %d, %v; want incomplete", full[:i], args, n, err)
		}
	}
}

func TestParseCommandPipelined(t *testing.T) {
	buf := []byte("*1\r\n$4\r\nPING\r\n*0\r\n*2\r\n$4\r\nECHO\r\n$2\r\nhi\r\n*1\r\n$3\r\nGE")
	var got [][]string
	for {
		args, n, err := ParseCommand(buf)
		if err != nil {
			t.Fatal(err)
		}
		if n == 0 {
			break
		}
		if args != nil {
			got = append(got, args)
		}
		buf = buf[n:]
	}
	want := [][]string{{"PING"}, {"ECHO", "hi"}}
	if !reflect.DeepEqual(got, want) || string(buf) != "*1\r\n$3\r\nGE" {
		t.Fatalf("got %q, leftover %q", got, buf)
	}
}

func TestParseCommandErrors(t *testing.T) {
	tests := []struct{ in, err string }{
		{"+OK\r\n", "Protocol error: expected '*', got '+'"},
		{"*abc\r\n", "Protocol error: invalid multibulk length"},
		{"*01\r\n", "Protocol error: invalid multibulk length"},
		{"*+1\r\n", "Protocol error: invalid multibulk length"},
		{"*-0\r\n", "Protocol error: invalid multibulk length"},
		{"*3000000000\r\n", "Protocol error: invalid multibulk length"},
		{"*99999999999999999999\r\n", "Protocol error: invalid multibulk length"},
		{"*" + strings.Repeat("1", maxLine+1), "Protocol error: too big mbulk count string"},
		{"*1\r\n:5\r\n", "Protocol error: expected '$', got ':'"},
		{"*1\r\n$-1\r\n", "Protocol error: invalid bulk length"},
		{"*1\r\n$x\r\n", "Protocol error: invalid bulk length"},
		{"*1\r\n$600000000\r\n", "Protocol error: invalid bulk length"},
		{"*1\r\n$" + strings.Repeat("1", maxLine+1), "Protocol error: too big bulk count string"},
		{"*1\r\n$3\r\nabcXY", "Protocol error: expected CRLF after bulk data"},
	}
	for _, tt := range tests {
		_, _, err := ParseCommand([]byte(tt.in))
		if err == nil || err.Error() != tt.err {
			t.Errorf("ParseCommand(%.20q): got %v, want %q", tt.in, err, tt.err)
		}
	}
}

func TestEncode(t *testing.T) {
	tests := []struct{ got, want string }{
		{string(AppendSimple(nil, "OK")), "+OK\r\n"},
		{string(AppendError(nil, "ERR bad")), "-ERR bad\r\n"},
		{string(AppendError(nil, "ERR a\r\n+OK")), "-ERR a  +OK\r\n"}, // no reply injection
		{string(AppendInt(nil, -42)), ":-42\r\n"},
		{string(AppendBulk(nil, "a\r\nb")), "$4\r\na\r\nb\r\n"},
		{string(AppendBulk(nil, "")), "$0\r\n\r\n"},
		{string(AppendNull(nil)), "$-1\r\n"},
		{string(AppendArray(nil, 2)), "*2\r\n"},
	}
	for _, tt := range tests {
		if tt.got != tt.want {
			t.Errorf("got %q, want %q", tt.got, tt.want)
		}
	}
}

// encodeCommand builds a command the way a Redis client sends it.
func encodeCommand(args []string) []byte {
	b := AppendArray(nil, len(args))
	for _, a := range args {
		b = AppendBulk(b, a)
	}
	return b
}

// FuzzParseCommand feeds random bytes to the parser. It must never panic, and
// anything it accepts must round-trip and must not be accepted early from a prefix.
func FuzzParseCommand(f *testing.F) {
	for _, s := range []string{
		"*1\r\n$4\r\nPING\r\n",
		"*3\r\n$3\r\nSET\r\n$1\r\nk\r\n$1\r\nv\r\n",
		"*2\r\n$4\r\nECHO\r\n$4\r\na\r\nb\r\n",
		"*0\r\n", "*-1\r\n", "*1\r\n$-1\r\n", "+OK\r\n", "*1\r\n$3\r\nab",
	} {
		f.Add([]byte(s))
	}
	f.Fuzz(func(t *testing.T, buf []byte) {
		args, n, err := ParseCommand(buf)
		if err != nil || n == 0 {
			return
		}
		if n > len(buf) {
			t.Fatalf("used %d bytes of %d", n, len(buf))
		}
		for i := range n {
			if a, m, e := ParseCommand(buf[:i]); m != 0 || e != nil {
				t.Fatalf("prefix of length %d parsed early: %q, %d, %v", i, a, m, e)
			}
		}
		if args == nil {
			return
		}
		enc := encodeCommand(args)
		again, m, err := ParseCommand(enc)
		if err != nil || m != len(enc) || !reflect.DeepEqual(again, args) {
			t.Fatalf("round trip: got %q, %d, %v; want %q", again, m, err, args)
		}
	})
}

// BenchmarkParsePipeline parses 100 pipelined SETs from one buffer, like the
// server does with a full read.
func BenchmarkParsePipeline(b *testing.B) {
	var buf []byte
	for range 100 {
		buf = append(buf, "*3\r\n$3\r\nSET\r\n$16\r\nkey:000000000042\r\n$3\r\nxxx\r\n"...)
	}
	b.SetBytes(int64(len(buf)))
	b.ReportAllocs()
	for b.Loop() {
		for pos := 0; pos < len(buf); {
			_, n, err := ParseCommand(buf[pos:])
			if err != nil || n == 0 {
				b.Fatal(err)
			}
			pos += n
		}
	}
}

// FuzzParseInt checks the hand-written ParseInt against the version it
// replaced, which used strconv: both must accept and reject the same inputs
// and give the same numbers.
func FuzzParseInt(f *testing.F) {
	for _, s := range []string{"0", "-0", "1", "-1", "01", "+1", " 1", "1 ", "", "-",
		"9223372036854775807", "9223372036854775808", "-9223372036854775808",
		"-9223372036854775809", "18446744073709551616", "99999999999999999999", "12a"} {
		f.Add(s)
	}
	f.Fuzz(func(t *testing.T, s string) {
		want, wantOK := referenceParseInt(s)
		got, ok := ParseInt(s)
		if ok != wantOK || got != want {
			t.Fatalf("ParseInt(%q) = %d, %v; strconv version gives %d, %v", s, got, ok, want, wantOK)
		}
		if gotB, okB := ParseInt([]byte(s)); okB != ok || gotB != got {
			t.Fatalf("ParseInt([]byte(%q)) = %d, %v; the string version gives %d, %v", s, gotB, okB, got, ok)
		}
	})
}

// referenceParseInt is ParseInt before step 9: strict checks, then strconv.
func referenceParseInt(b string) (int64, bool) {
	if b == "0" {
		return 0, true
	}
	first := 0
	if len(b) > 0 && b[0] == '-' {
		first = 1
	}
	if len(b) <= first || b[first] < '1' || b[first] > '9' {
		return 0, false
	}
	n, err := strconv.ParseInt(b, 10, 64)
	if err != nil {
		return 0, false // strconv returns a clamped value on overflow; callers ignore it
	}
	return n, true
}
