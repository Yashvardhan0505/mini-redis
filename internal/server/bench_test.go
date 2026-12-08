package server

import (
	"bufio"
	"net"
	"strconv"
	"testing"

	"github.com/Yashvardhan0505/mini-redis/internal/resp"
	"github.com/Yashvardhan0505/mini-redis/internal/store"
)

// BenchmarkPipelined measures the server's own work per command: one client
// sends batches of 100 commands over a real TCP connection and reads every
// reply, so network round trips are a small share. Profile it with
//
//	go test -run '^$' -bench Pipelined -cpuprofile cpu.out ./internal/server
func BenchmarkPipelined(b *testing.B) {
	for _, bc := range []struct {
		name string
		args []string
	}{
		{"SET", []string{"SET", "key:000000000042", "xxx"}},
		{"GET", []string{"GET", "key:000000000042"}},
		{"INCR", []string{"INCR", "counter:000000000042"}},
		{"LPUSH", []string{"LPUSH", "mylist", "xxx"}},
		{"LRANGE_10", []string{"LRANGE", "mylist", "0", "9"}},
	} {
		b.Run(bc.name, func(b *testing.B) {
			ln, err := net.Listen("tcp", "127.0.0.1:0")
			if err != nil {
				b.Fatal(err)
			}
			defer ln.Close()
			db := store.New()
			db.Set("key:000000000042", "xxx", store.SetOptions{})
			for i := range 10 {
				db.Push("mylist", true, strconv.Itoa(i))
			}
			go Serve(ln, db, nil)
			conn, err := net.Dial("tcp", ln.Addr().String())
			if err != nil {
				b.Fatal(err)
			}
			defer conn.Close()
			r := bufio.NewReaderSize(conn, 64*1024)

			const batch = 100
			var cmd []byte
			for range batch {
				cmd = resp.AppendArray(cmd, len(bc.args))
				for _, a := range bc.args {
					cmd = resp.AppendBulk(cmd, a)
				}
			}
			b.ReportAllocs()
			b.ResetTimer()
			for sent := 0; sent < b.N; sent += batch {
				if _, err := conn.Write(cmd); err != nil {
					b.Fatal(err)
				}
				for range batch {
					if _, err := readReply(r); err != nil {
						b.Fatal(err)
					}
				}
			}
		})
	}
}
