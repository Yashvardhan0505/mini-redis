package main

import (
	"bufio"
	"context"
	"io"
	"os/exec"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
)

// TestKillMidWriteLosesNoAcknowledgedWrite is step 6's proof. Clients write
// nonstop while the server is killed (SIGKILL on Linux, like kill -9). After a
// restart, every write that got an OK must still be there.
func TestKillMidWriteLosesNoAcknowledgedWrite(t *testing.T) {
	if testing.Short() {
		t.Skip("builds and runs the real binary")
	}
	dir := t.TempDir()
	bin := filepath.Join(dir, "mini-redis")
	if runtime.GOOS == "windows" {
		bin += ".exe"
	}
	if out, err := exec.Command("go", "build", "-o", bin, ".").CombinedOutput(); err != nil {
		t.Fatalf("build: %v\n%s", err, out)
	}
	aofPath := filepath.Join(dir, "appendonly.aof")

	srv, addr := start(t, bin, aofPath)
	rdb := client(addr)
	var (
		mu    sync.Mutex
		acked []string // keys whose SET got an OK
		wg    sync.WaitGroup
	)
	for w := range 16 {
		wg.Go(func() {
			for i := 0; ; i++ {
				k := "w" + strconv.Itoa(w) + ":" + strconv.Itoa(i)
				if rdb.Set(context.Background(), k, k, 0).Err() != nil {
					return // the server is gone
				}
				mu.Lock()
				acked = append(acked, k)
				mu.Unlock()
			}
		})
	}
	time.Sleep(500 * time.Millisecond)
	if err := srv.Process.Kill(); err != nil {
		t.Fatal(err)
	}
	srv.Wait()
	wg.Wait()
	rdb.Close()
	if len(acked) < 100 {
		t.Fatalf("only %d writes before the kill; the test proves nothing", len(acked))
	}

	srv, addr = start(t, bin, aofPath)
	defer func() { srv.Process.Kill(); srv.Wait() }()
	rdb = client(addr)
	defer rdb.Close()
	lost := 0
	for _, k := range acked {
		if v, err := rdb.Get(context.Background(), k).Result(); err != nil || v != k {
			lost++
		}
	}
	if lost > 0 {
		t.Fatalf("%d of %d acknowledged writes lost", lost, len(acked))
	}
	t.Logf("all %d acknowledged writes survived the kill", len(acked))
}

// start runs the server on a free port and returns once it is listening.
func start(t *testing.T, bin, aofPath string) (*exec.Cmd, string) {
	t.Helper()
	cmd := exec.Command(bin, "-addr", "127.0.0.1:0", "-aof", aofPath, "-appendfsync", "always")
	stderr, err := cmd.StderrPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	lines := bufio.NewScanner(stderr)
	for lines.Scan() {
		if _, addr, ok := strings.Cut(lines.Text(), "listening on "); ok {
			go io.Copy(io.Discard, stderr) // keep the pipe drained
			return cmd, addr
		}
	}
	cmd.Process.Kill()
	cmd.Wait()
	t.Fatal("server exited before listening")
	return nil, ""
}

func client(addr string) *redis.Client {
	return redis.NewClient(&redis.Options{
		Addr: addr, Protocol: 2, DisableIdentity: true,
		MaxRetries: -1, // a retry could hide which attempt was acknowledged
		PoolSize:   16,
	})
}
