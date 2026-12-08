package server

import (
	"errors"
	"io"
	"net"
	"strings"
	"testing"
	"time"
)

// start runs a server on a free port and returns a connected client.
func start(t *testing.T) net.Conn {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { ln.Close() })
	go Serve(ln)

	conn, err := net.Dial("tcp", ln.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { conn.Close() })
	conn.SetDeadline(time.Now().Add(5 * time.Second))
	return conn
}

func send(t *testing.T, conn net.Conn, s string) {
	t.Helper()
	if _, err := conn.Write([]byte(s)); err != nil {
		t.Fatal(err)
	}
}

func expect(t *testing.T, conn net.Conn, want string) {
	t.Helper()
	got := make([]byte, len(want))
	if _, err := io.ReadFull(conn, got); err != nil {
		t.Fatalf("reading %q: %v (got %q)", want, err, got)
	}
	if string(got) != want {
		t.Fatalf("got %q, want %q", got, want)
	}
}

func TestPing(t *testing.T) {
	conn := start(t)
	send(t, conn, "*1\r\n$4\r\nPING\r\n")
	expect(t, conn, "+PONG\r\n")
}

func TestPipelinedCommandsInOneWrite(t *testing.T) {
	conn := start(t)
	send(t, conn, "*1\r\n$4\r\nPING\r\n*2\r\n$4\r\nECHO\r\n$2\r\nhi\r\n*1\r\n$4\r\nPING\r\n")
	expect(t, conn, "+PONG\r\n$2\r\nhi\r\n+PONG\r\n")
}

func TestCommandSplitAcrossWrites(t *testing.T) {
	conn := start(t)
	for _, part := range []string{"*2\r\n$4\r", "\nECHO\r\n$5\r\nhel", "lo\r\n"} {
		send(t, conn, part)
		time.Sleep(10 * time.Millisecond) // make the server see separate reads
	}
	expect(t, conn, "$5\r\nhello\r\n")
}

func TestLargeValue(t *testing.T) {
	conn := start(t)
	big := make([]byte, 3*readSize) // bigger than the read buffer
	for i := range big {
		big[i] = 'a' + byte(i%26)
	}
	go conn.Write([]byte("*2\r\n$4\r\nECHO\r\n$49152\r\n" + string(big) + "\r\n")) // write while we read
	expect(t, conn, "$49152\r\n"+string(big)+"\r\n")
}

func TestProtocolErrorClosesConnection(t *testing.T) {
	conn := start(t)
	send(t, conn, "*1\r\n$4\r\nPING\r\nHELLO\r\n")
	expect(t, conn, "+PONG\r\n-ERR Protocol error: expected '*', got 'H'\r\n")
	if n, err := conn.Read(make([]byte, 1)); err != io.EOF {
		t.Fatalf("connection still open: read %d bytes, err %v", n, err)
	}
}

// failOnce is a listener whose first Accept fails, like "too many open files".
type failOnce struct {
	net.Listener
	failed bool
}

func (l *failOnce) Accept() (net.Conn, error) {
	if !l.failed {
		l.failed = true
		return nil, errors.New("accept: too many open files")
	}
	return l.Listener.Accept()
}

func TestAcceptErrorDoesNotStopServer(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { done <- Serve(&failOnce{Listener: ln}) }()

	conn, err := net.Dial("tcp", ln.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	conn.SetDeadline(time.Now().Add(5 * time.Second))
	send(t, conn, "*1\r\n$4\r\nPING\r\n")
	expect(t, conn, "+PONG\r\n")

	ln.Close()
	if err := <-done; err != nil {
		t.Fatalf("Serve returned %v after the listener closed, want nil", err)
	}
}

func TestQueryBufferLimitClosesConnection(t *testing.T) {
	client, srv := net.Pipe()
	defer client.Close()
	const limit = 64 * 1024
	go handle(srv, limit)

	// One ECHO whose value is 4x the limit; the server must give up mid-way.
	go client.Write([]byte("*2\r\n$4\r\nECHO\r\n$262144\r\n" + strings.Repeat("x", 4*limit) + "\r\n"))
	client.SetReadDeadline(time.Now().Add(5 * time.Second))
	if n, err := client.Read(make([]byte, 1)); err != io.EOF {
		t.Fatalf("want the server to close the connection; read %d bytes, err %v", n, err)
	}
}
