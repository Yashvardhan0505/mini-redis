// Package server accepts TCP connections and runs each client's commands.
package server

import (
	"errors"
	"log"
	"net"
	"slices"
	"time"

	"github.com/Yashvardhan0505/mini-redis/internal/commands"
	"github.com/Yashvardhan0505/mini-redis/internal/resp"
	"github.com/Yashvardhan0505/mini-redis/internal/store"
)

const (
	readSize    = 16 * 1024
	shrinkAbove = 64 * 1024 // idle buffers bigger than this are released
	flushAbove  = 64 * 1024 // send replies once this much is waiting
)

// maxQueryBuffer matches Redis's client-query-buffer-limit: a client whose
// unfinished command grows past it is disconnected.
const maxQueryBuffer = 1 << 30

// Serve accepts connections on ln until it is closed, one goroutine per client.
// All clients share db. If persist is not nil, it runs before every reply, so
// no change is acknowledged before it is saved (the AOF's Flush); if it
// fails, the client is disconnected without its replies.
// Other accept errors (such as "too many open files") are logged and retried,
// so one failed connection never stops the server.
func Serve(ln net.Listener, db *store.Store, persist func() error) error {
	for {
		conn, err := ln.Accept()
		if errors.Is(err, net.ErrClosed) {
			return nil
		}
		if err != nil {
			log.Printf("accept: %v", err)
			time.Sleep(10 * time.Millisecond) // give the system a moment to free resources
			continue
		}
		go handle(conn, db, persist, maxQueryBuffer)
	}
}

// handle reads commands from one client and writes the replies. All replies
// for one read are sent in a single write, so pipelined commands are cheap.
// A client whose unfinished command needs more than maxQuery bytes is closed.
func handle(conn net.Conn, db *store.Store, persist func() error, maxQuery int) {
	defer conn.Close()
	send := func(b []byte) error {
		if persist != nil {
			if err := persist(); err != nil {
				log.Printf("closing %s: not saved: %v", conn.RemoteAddr(), err)
				return err
			}
		}
		_, err := conn.Write(b)
		return err
	}
	buf := make([]byte, 0, readSize)
	var out []byte
	for {
		if cap(buf)-len(buf) < readSize/2 {
			if len(buf) >= maxQuery {
				log.Printf("closing %s: query buffer over %d bytes", conn.RemoteAddr(), maxQuery)
				return
			}
			buf = slices.Grow(buf, readSize) // a command bigger than the buffer
		}
		n, readErr := conn.Read(buf[len(buf):cap(buf)])
		buf = buf[:len(buf)+n]

		out = out[:0]
		pos := 0
		for {
			args, used, err := resp.ParseCommand(buf[pos:])
			if err != nil {
				// Like Redis: report the protocol error, then hang up.
				send(resp.AppendError(out, "ERR "+err.Error()))
				return
			}
			if used == 0 {
				break
			}
			pos += used
			if args != nil {
				out = commands.Execute(db, out, args)
			}
			// Many pipelined GETs of a big value must not pile up in memory.
			if len(out) >= flushAbove {
				if send(out) != nil {
					return
				}
				out = out[:0]
			}
		}
		buf = buf[:copy(buf, buf[pos:])] // keep only the unparsed tail

		if len(out) > 0 && send(out) != nil {
			return
		}
		if readErr != nil {
			return
		}

		// Release memory a big command or reply left behind.
		if len(buf) == 0 && cap(buf) > shrinkAbove {
			buf = make([]byte, 0, readSize)
		}
		if cap(out) > shrinkAbove {
			out = nil
		}
	}
}
