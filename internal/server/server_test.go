package server

import (
	"bufio"
	"errors"
	"fmt"
	"io"
	"net"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/Yashvardhan0505/mini-redis/internal/resp"
	"github.com/Yashvardhan0505/mini-redis/internal/store"
)

// start runs a server on a free port and returns a connected client.
func start(t *testing.T) net.Conn {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { ln.Close() })
	go Serve(ln, store.New(), nil)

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
	go func() { done <- Serve(&failOnce{Listener: ln}, store.New(), nil) }()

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
	go handle(srv, store.New(), nil, limit)

	// One ECHO whose value is 4x the limit; the server must give up mid-way.
	go client.Write([]byte("*2\r\n$4\r\nECHO\r\n$262144\r\n" + strings.Repeat("x", 4*limit) + "\r\n"))
	client.SetReadDeadline(time.Now().Add(5 * time.Second))
	if n, err := client.Read(make([]byte, 1)); err != io.EOF {
		t.Fatalf("want the server to close the connection; read %d bytes, err %v", n, err)
	}
}

// If saving fails, the client must not get its OK: the write is not durable.
func TestUnsavedWriteGetsNoReply(t *testing.T) {
	client, srv := net.Pipe()
	defer client.Close()
	failed := errors.New("disk full")
	go handle(srv, store.New(), func() error { return failed }, maxQueryBuffer)

	go client.Write([]byte("*3\r\n$3\r\nSET\r\n$1\r\nk\r\n$1\r\nv\r\n"))
	client.SetReadDeadline(time.Now().Add(5 * time.Second))
	if n, err := client.Read(make([]byte, 64)); err != io.EOF {
		t.Fatalf("want the connection closed with no reply; read %d bytes, err %v", n, err)
	}
}

// roundTrip sends one command and reads one reply. It understands the reply
// types the server sends so far: simple strings, errors and bulk strings.
func roundTrip(conn net.Conn, r *bufio.Reader, args ...string) (string, error) {
	cmd := resp.AppendArray(nil, len(args))
	for _, a := range args {
		cmd = resp.AppendBulk(cmd, a)
	}
	if _, err := conn.Write(cmd); err != nil {
		return "", err
	}
	line, err := r.ReadString('\n')
	if err != nil || line[0] != '$' || line == "$-1\r\n" {
		return line, err
	}
	n, err := strconv.Atoi(line[1 : len(line)-2])
	if err != nil {
		return "", err
	}
	body := make([]byte, n+2)
	_, err = io.ReadFull(r, body)
	return string(body[:n]), err
}

// TestThousandConcurrentClients is step 3's proof: 1,000 clients connected at
// once, all reading and writing the shared store at the same time. CI runs it
// under the race detector, which fails the test on any unsafe memory access.
func TestThousandConcurrentClients(t *testing.T) {
	const clients, rounds = 1000, 10
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	db := store.New()
	go Serve(ln, db, nil)

	// Connect everyone first, so all 1,000 connections are open at once.
	conns := make([]net.Conn, clients)
	for i := range conns {
		if conns[i], err = net.Dial("tcp", ln.Addr().String()); err != nil {
			t.Fatalf("client %d: %v", i, err)
		}
		defer conns[i].Close()
		conns[i].SetDeadline(time.Now().Add(60 * time.Second))
	}

	start := make(chan struct{})
	var wg sync.WaitGroup
	for i, conn := range conns {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			r := bufio.NewReader(conn)
			key := fmt.Sprintf("key:%d", i)
			for round := range rounds {
				val := fmt.Sprintf("v%d-%d", i, round)
				if got, err := roundTrip(conn, r, "SET", key, val); err != nil || got != "+OK\r\n" {
					t.Errorf("client %d SET: %q, %v", i, got, err)
					return
				}
				if got, err := roundTrip(conn, r, "GET", key); err != nil || got != val {
					t.Errorf("client %d GET own key: %q, %v; want %q", i, got, err, val)
					return
				}
				// Everyone fights over one shared key too.
				if _, err := roundTrip(conn, r, "SET", "shared", strconv.Itoa(i)); err != nil {
					t.Errorf("client %d SET shared: %v", i, err)
					return
				}
				got, err := roundTrip(conn, r, "GET", "shared")
				if n, convErr := strconv.Atoi(got); err != nil || convErr != nil || n < 0 || n >= clients {
					t.Errorf("client %d GET shared: %q, %v", i, got, err)
					return
				}
			}
		}()
	}
	close(start)
	wg.Wait()

	for i := range clients {
		want := fmt.Sprintf("v%d-%d", i, rounds-1)
		if got, _, _ := db.Get(fmt.Sprintf("key:%d", i)); got != want {
			t.Errorf("key:%d = %q, want %q", i, got, want)
		}
	}
}

// Five pipelined GETs of a 100 KB value go past flushAbove, so the server must
// send replies mid-batch. Every reply must still arrive whole and in order.
func TestPipelinedRepliesAreFlushedInOrder(t *testing.T) {
	conn := start(t)
	big := strings.Repeat("v", 100*1024)
	set := resp.AppendArray(nil, 3)
	for _, a := range []string{"SET", "big", big} {
		set = resp.AppendBulk(set, a)
	}
	send(t, conn, string(set))
	expect(t, conn, "+OK\r\n")

	get := string(resp.AppendBulk(resp.AppendBulk(resp.AppendArray(nil, 2), "GET"), "big"))
	send(t, conn, strings.Repeat(get, 5))
	for range 5 {
		expect(t, conn, string(resp.AppendBulk(nil, big)))
	}
}
