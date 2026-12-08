// Package resp parses client commands and encodes replies in RESP2, the Redis
// wire protocol. It works on byte slices only, with no networking.
package resp

import (
	"bytes"
	"errors"
	"fmt"
	"math"
	"strconv"
	"strings"
)

// Limits match real Redis defaults.
const (
	maxLine     = 64 * 1024         // PROTO_INLINE_MAX_SIZE: longest count line
	maxBulk     = 512 * 1024 * 1024 // proto-max-bulk-len
	maxPrealloc = 1024              // never trust a client's count for allocation
)

var (
	crlf = []byte("\r\n")

	errTooBigMbulk  = errors.New("Protocol error: too big mbulk count string")
	errInvalidMbulk = errors.New("Protocol error: invalid multibulk length")
	errTooBigBulk   = errors.New("Protocol error: too big bulk count string")
	errInvalidBulk  = errors.New("Protocol error: invalid bulk length")
	errBulkEnd      = errors.New("Protocol error: expected CRLF after bulk data")
)

// ParseCommand parses one command (an array of bulk strings) from the start of buf.
//
// It returns the arguments and how many bytes it used:
//   - n == 0, err == nil: buf holds only part of a command; read more and call again.
//   - n > 0, args == nil: an empty command (*0 or *-1) was skipped, like Redis does.
//   - err != nil: the client broke the protocol; reply with the error and close.
//
// Call it in a loop to handle several pipelined commands in one buffer.
//
// shortcut: an incomplete command is parsed again from the start on the next call,
// so a huge command arriving in many small reads costs O(n^2); keep parser state
// between calls if a profile shows it matters (step 9's did not).
func ParseCommand(buf []byte) (args []string, n int, err error) {
	if len(buf) == 0 {
		return nil, 0, nil
	}
	if buf[0] != '*' {
		// shortcut: inline commands (plain "PING\r\n" from telnet) are not supported;
		// add them if a tool we test against needs them.
		return nil, 0, fmt.Errorf("Protocol error: expected '*', got '%c'", buf[0])
	}
	count, pos, err := readCount(buf, 1, errTooBigMbulk, errInvalidMbulk)
	if err != nil || pos == 0 {
		return nil, 0, err
	}
	if count > math.MaxInt32 {
		return nil, 0, errInvalidMbulk
	}
	if count <= 0 {
		return nil, pos, nil
	}

	args = make([]string, 0, min(count, maxPrealloc))
	for int64(len(args)) < count {
		if pos >= len(buf) {
			return nil, 0, nil
		}
		if buf[pos] != '$' {
			return nil, 0, fmt.Errorf("Protocol error: expected '$', got '%c'", buf[pos])
		}
		size, next, err := readCount(buf, pos+1, errTooBigBulk, errInvalidBulk)
		if err != nil || next == 0 {
			return nil, 0, err
		}
		if size < 0 || size > maxBulk {
			return nil, 0, errInvalidBulk
		}
		end := next + int(size)
		if end+2 > len(buf) {
			return nil, 0, nil
		}
		if buf[end] != '\r' || buf[end+1] != '\n' {
			return nil, 0, errBulkEnd
		}
		args = append(args, string(buf[next:end]))
		pos = end + 2
	}
	return args, pos, nil
}

// readCount reads the number on the line starting at buf[start] and returns it
// with the index just after its CRLF. next == 0 means the line is not complete yet.
func readCount(buf []byte, start int, tooBig, invalid error) (n int64, next int, err error) {
	line := buf[start:]
	// Fast path: the first '\r' ends the line. IndexByte is much cheaper
	// than searching for "\r\n", and count lines are a few bytes long.
	i := bytes.IndexByte(line[:min(len(line), maxLine+1)], '\r')
	if i < 0 || i+1 == len(line) || line[i+1] != '\n' {
		// Partial, too long, or a stray '\r': the full search decides, so
		// the result is exactly what it was before the fast path.
		i = bytes.Index(line[:min(len(line), maxLine+2)], crlf)
	}
	if i < 0 {
		if len(line) > maxLine {
			return 0, 0, tooBig
		}
		return 0, 0, nil
	}
	n, ok := ParseInt(line[:i])
	if !ok {
		return 0, 0, invalid
	}
	return n, start + i + 2, nil
}

// ParseInt is strict like Redis's string2ll: no '+', no spaces, no leading
// zeros, no "-0", and it must fit in an int64. INCR and SET EX use it too.
func ParseInt[T string | []byte](b T) (int64, bool) {
	if len(b) == 1 && b[0] == '0' {
		return 0, true
	}
	first := 0
	if len(b) > 0 && b[0] == '-' {
		first = 1
	}
	// Up to 19 digits fit in a uint64 without overflow (max ~1.8e19).
	if len(b) <= first || b[first] < '1' || b[first] > '9' || len(b)-first > 19 {
		return 0, false
	}
	// One pass over the digits: the profile showed strconv.ParseInt (and
	// the string conversion for it) as a big share of parsing each command.
	var u uint64
	for i := first; i < len(b); i++ {
		c := b[i]
		if c < '0' || c > '9' {
			return 0, false
		}
		u = u*10 + uint64(c-'0')
	}
	if first == 1 {
		if u > 1<<63 {
			return 0, false
		}
		return -int64(u), true // u == 1<<63 wraps to math.MinInt64, which is right
	}
	if u > math.MaxInt64 {
		return 0, false
	}
	return int64(u), true
}

// Reply encoders. Each appends one RESP value to b and returns the result.

// AppendSimple appends a simple string, e.g. +OK.
func AppendSimple(b []byte, s string) []byte {
	return append(append(append(b, '+'), oneLine(s)...), crlf...)
}

// AppendError appends an error, e.g. -ERR unknown command.
func AppendError(b []byte, msg string) []byte {
	return append(append(append(b, '-'), oneLine(msg)...), crlf...)
}

// AppendInt appends an integer, e.g. :42.
func AppendInt(b []byte, n int64) []byte {
	return append(strconv.AppendInt(append(b, ':'), n, 10), crlf...)
}

// AppendBulk appends a bulk string, which may hold any bytes.
func AppendBulk(b []byte, s string) []byte {
	b = append(strconv.AppendInt(append(b, '$'), int64(len(s)), 10), crlf...)
	return append(append(b, s...), crlf...)
}

// AppendNull appends the null bulk string ($-1), Redis's "no value".
func AppendNull(b []byte) []byte {
	return append(b, "$-1\r\n"...)
}

// AppendArray appends an array header; the caller then appends n values.
func AppendArray(b []byte, n int) []byte {
	return append(strconv.AppendInt(append(b, '*'), int64(n), 10), crlf...)
}

// oneLine replaces CR and LF with spaces. Error text can echo client input, and a
// raw newline would let a client inject fake replies (Redis does the same).
func oneLine(s string) string {
	if !strings.ContainsAny(s, "\r\n") { // fast path: "+OK" is sent on every SET
		return s
	}
	return strings.NewReplacer("\r", " ", "\n", " ").Replace(s)
}
