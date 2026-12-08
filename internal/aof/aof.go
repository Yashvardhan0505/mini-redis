// Package aof saves every change to an append-only file (AOF) and replays it
// on startup, like Redis's appendonly mode. The file is plain RESP commands,
// the same format as Redis's single-file AOF (before 7.0).
package aof

import (
	"cmp"
	"errors"
	"fmt"
	"io/fs"
	"log"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/Yashvardhan0505/mini-redis/internal/commands"
	"github.com/Yashvardhan0505/mini-redis/internal/resp"
	"github.com/Yashvardhan0505/mini-redis/internal/store"
)

// Policy says when the file is fsynced, Redis's appendfsync.
type Policy int

const (
	// Always fsyncs before any reply is sent, so an acknowledged write
	// survives even a power cut. Clients that reply at the same moment share
	// one fsync (group commit).
	Always Policy = iota
	// EverySec fsyncs once a second. The data still reaches the operating
	// system before each reply, so a crash of this process loses nothing; a
	// power cut can lose about a second.
	EverySec
)

// ParsePolicy reads "always" or "everysec".
func ParsePolicy(s string) (Policy, error) {
	switch s {
	case "always":
		return Always, nil
	case "everysec":
		return EverySec, nil
	}
	return 0, fmt.Errorf("appendfsync must be always or everysec, not %q", s)
}

// Redis's defaults (auto-aof-rewrite-percentage 100, -min-size 64mb):
// rewrite once the file is 64 MB and twice its size after the last rewrite.
const rewriteMinSize = 64 << 20

// Log is an open AOF. It is safe for use by many goroutines.
type Log struct {
	path   string
	policy Policy
	db     *store.Store
	stop   chan struct{}

	rewriteMu sync.Mutex // one rewrite at a time

	syncMu sync.Mutex // one fsync or file swap at a time; taken before mu
	synced int64      // appended bytes known to be on disk; guarded by syncMu

	mu         sync.Mutex
	f          *os.File
	buf        []byte // appended but not yet written to f
	rewriting  bool
	side       []byte // during a rewrite, a copy of every append
	appended   int64  // bytes ever appended, across rewrites
	size       int64  // current file size
	base       int64  // file size after the last rewrite or load
	rewriteMin int64
	err        error // first write error; once set, nothing is acknowledged again
}

// Open replays the file at path into db (creating it if missing), then logs
// every change db makes. db must be new and not yet shared.
func Open(path string, policy Policy, db *store.Store) (*Log, error) {
	var size int64
	var err error
	db.Load(func() { size, err = load(path, db) }) // expiry paused, like Redis
	if err != nil {
		return nil, err
	}
	f, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_APPEND, 0o644)
	if err != nil {
		return nil, err
	}
	l := &Log{path: path, policy: policy, db: db, stop: make(chan struct{}),
		f: f, size: size, base: size, rewriteMin: rewriteMinSize}
	db.SetLog(l.append)
	// Also under Always: changes no reply flushes (expiry's DELs on an idle
	// server) would otherwise wait in memory.
	go l.syncEverySecond()
	return l, nil
}

// load runs every command in the file against db. A command cut off at the
// end (the process died mid-write) is dropped and the file truncated, like
// Redis's aof-load-truncated; damage anywhere else stops the load.
func load(path string, db *store.Store) (int64, error) {
	// shortcut: reads the whole file into memory; stream it if files outgrow RAM.
	data, err := os.ReadFile(path)
	if errors.Is(err, fs.ErrNotExist) {
		return 0, nil
	}
	if err != nil {
		return 0, err
	}
	var out []byte
	pos := 0
	for pos < len(data) {
		args, n, err := resp.ParseCommand(data[pos:])
		if err != nil {
			return 0, fmt.Errorf("%s: bad data at byte %d: %v", path, pos, err)
		}
		if n == 0 {
			log.Printf("aof: %s ends with a partial command; dropping its last %d bytes", path, len(data)-pos)
			if err := os.Truncate(path, int64(pos)); err != nil {
				return 0, err
			}
			break
		}
		if args != nil {
			out = commands.Execute(db, out[:0], args)
			if out[0] == '-' {
				return 0, fmt.Errorf("%s: command at byte %d failed: %s", path, pos, strings.TrimSpace(string(out)))
			}
		}
		pos += n
	}
	return int64(pos), nil
}

// append is the store's log hook; it runs under the store's lock, so the
// file gets changes in the order they happened.
func (l *Log) append(args ...string) {
	l.mu.Lock()
	defer l.mu.Unlock()
	start := len(l.buf)
	l.buf = appendCommand(l.buf, args...)
	l.appended += int64(len(l.buf) - start)
	if l.rewriting {
		l.side = append(l.side, l.buf[start:]...)
	}
}

func appendCommand(b []byte, args ...string) []byte {
	b = resp.AppendArray(b, len(args))
	for _, a := range args {
		b = resp.AppendBulk(b, a)
	}
	return b
}

// Flush makes every change so far durable before a reply acknowledges it.
// The server calls it before each reply: it writes them to the file, and
// under Always it also fsyncs. An error means they may not be saved, so the
// reply must not be sent.
func (l *Log) Flush() error {
	if l.policy == Always {
		return l.sync()
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.write()
}

// write hands buf to the operating system. The caller must hold l.mu.
func (l *Log) write() error {
	if l.err == nil && len(l.buf) > 0 {
		var n int
		n, l.err = l.f.Write(l.buf)
		l.size += int64(n)
		l.buf = l.buf[:0]
		if cap(l.buf) > 1<<20 {
			l.buf = nil // release what a burst of big writes left behind
		}
		if l.size >= l.rewriteMin && l.size >= 2*l.base && l.rewriteMu.TryLock() {
			go func() {
				defer l.rewriteMu.Unlock()
				if err := l.rewrite(); err != nil {
					log.Printf("aof: rewrite: %v (next try when the file doubles again)", err)
					// Without this, every write would start another full
					// snapshot that pauses all clients, e.g. on a nearly full disk.
					l.mu.Lock()
					l.base = l.size
					l.mu.Unlock()
				}
			}()
		}
	}
	return l.err
}

// sync writes and fsyncs everything appended so far. The fsync runs without
// l.mu, so clients keep appending meanwhile; clients that arrive during it
// wait on syncMu and then share the next fsync.
func (l *Log) sync() error {
	l.mu.Lock()
	target := l.appended
	l.mu.Unlock()

	l.syncMu.Lock()
	defer l.syncMu.Unlock()
	if l.synced >= target {
		return nil // an fsync that started after our changes already covered them
	}
	l.mu.Lock()
	err := l.write()
	end, f := l.appended, l.f
	l.mu.Unlock()
	if err == nil {
		err = f.Sync()
	}
	if err != nil {
		// A failed fsync may have dropped the data, and retrying can report
		// success anyway (Linux), so never trust this file again.
		l.mu.Lock()
		l.err = cmp.Or(l.err, err)
		l.mu.Unlock()
		return err
	}
	l.synced = end
	return nil
}

func (l *Log) syncEverySecond() {
	t := time.NewTicker(time.Second)
	defer t.Stop()
	for {
		select {
		case <-l.stop:
			return
		case <-t.C:
			if err := l.sync(); err != nil {
				log.Printf("aof: fsync: %v", err)
			}
		}
	}
}

// Rewrite replaces the file with the shortest one that rebuilds the current
// keys: one SET per string, RPUSH (and PEXPIREAT) per list. Clients keep running while it works. It also runs on
// its own when the file has doubled since the last rewrite (from 64 MB).
func (l *Log) Rewrite() error {
	l.rewriteMu.Lock()
	defer l.rewriteMu.Unlock()
	return l.rewrite()
}

func (l *Log) rewrite() (err error) {
	tmpPath := l.path + ".rewrite"
	// shortcut: builds the snapshot in memory under the store lock, which pauses
	// clients for a moment (Redis forks instead); stream it if that pause shows.
	var snap []byte
	l.db.Snapshot(func() {
		// From here on, every change is also copied to side, so nothing that
		// happens after the snapshot is missed.
		l.mu.Lock()
		l.rewriting, l.side = true, nil
		l.mu.Unlock()
	}, func(key, value string, items []string, expireAt int64) {
		switch {
		case items != nil:
			// RPUSH in batches of 64, like Redis, so no single command is huge.
			for len(items) > 0 {
				n := min(len(items), 64)
				snap = appendCommand(snap, append([]string{"RPUSH", key}, items[:n]...)...)
				items = items[n:]
			}
			if expireAt != 0 {
				snap = appendCommand(snap, "PEXPIREAT", key, strconv.FormatInt(expireAt, 10))
			}
		case expireAt == 0:
			snap = appendCommand(snap, "SET", key, value)
		default:
			snap = appendCommand(snap, "SET", key, value, "PXAT", strconv.FormatInt(expireAt, 10))
		}
	})
	defer func() {
		if err != nil {
			l.mu.Lock()
			l.rewriting, l.side = false, nil
			l.mu.Unlock()
			os.Remove(tmpPath)
		}
	}()

	tmp, err := os.Create(tmpPath)
	if err != nil {
		return err
	}
	defer tmp.Close()
	if _, err := tmp.Write(snap); err != nil {
		return err
	}

	// Swap files with every client paused, so no change lands in between.
	l.syncMu.Lock()
	defer l.syncMu.Unlock()
	l.mu.Lock()
	defer l.mu.Unlock()
	if _, err := tmp.Write(l.side); err != nil {
		return err
	}
	if err := tmp.Sync(); err != nil {
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	// Windows cannot replace a file that is open, so close the old one first
	// and reopen whichever file ends up at path.
	l.f.Close()
	renameErr := os.Rename(tmpPath, l.path)
	if l.f, err = os.OpenFile(l.path, os.O_WRONLY|os.O_APPEND, 0); err != nil {
		l.err = err // no file to write to: stop acknowledging writes
		return err
	}
	if renameErr != nil {
		return renameErr // the old file is intact and still has buf to come
	}
	syncDir(filepath.Dir(l.path))

	// The new file already holds everything in buf (it is in side), on disk.
	l.size = int64(len(snap) + len(l.side))
	l.base = l.size
	l.buf, l.rewriting, l.side = l.buf[:0], false, nil
	l.synced = l.appended
	return nil
}

// syncDir makes a rename durable on Linux. Windows cannot open a directory
// this way and doesn't need it, so errors are ignored.
func syncDir(dir string) {
	if d, err := os.Open(dir); err == nil {
		d.Sync()
		d.Close()
	}
}

// Close fsyncs everything and closes the file.
func (l *Log) Close() error {
	close(l.stop)
	l.rewriteMu.Lock() // let a running rewrite finish
	defer l.rewriteMu.Unlock()
	err := l.sync()
	l.mu.Lock()
	defer l.mu.Unlock()
	return errors.Join(err, l.f.Close())
}
