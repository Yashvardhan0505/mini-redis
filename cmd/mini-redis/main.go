// Command mini-redis runs a small Redis-compatible server.
package main

import (
	"flag"
	"log"
	"net"
	"net/http"
	_ "net/http/pprof" // registers /debug/pprof, served only with -pprof
	"time"

	"github.com/Yashvardhan0505/mini-redis/internal/aof"
	"github.com/Yashvardhan0505/mini-redis/internal/server"
	"github.com/Yashvardhan0505/mini-redis/internal/store"
)

func main() {
	// Localhost only by default: there is no password, so opening it to the network
	// must be a choice (-addr :6379), like Redis's protected mode.
	addr := flag.String("addr", "127.0.0.1:6379", "address to listen on")
	aofPath := flag.String("aof", "", "append-only file to save every change to and reload on start (off if empty)")
	fsync := flag.String("appendfsync", "everysec", "when to fsync the append-only file: always or everysec")
	pprofAddr := flag.String("pprof", "", "serve Go's profiler on this address, e.g. 127.0.0.1:6060 (off if empty)")
	flag.Parse()

	if *pprofAddr != "" {
		// Profiles show code and memory, so keep this on localhost too.
		go func() { log.Printf("pprof: %v", http.ListenAndServe(*pprofAddr, nil)) }()
	}

	// Before the file: if the port is taken, another server is probably running
	// and writing to it. Clients that connect while the file loads just wait.
	ln, err := net.Listen("tcp", *addr)
	if err != nil {
		log.Fatal(err)
	}

	db := store.New()
	var persist func() error
	if *aofPath != "" {
		policy, err := aof.ParsePolicy(*fsync)
		if err != nil {
			log.Fatal(err)
		}
		l, err := aof.Open(*aofPath, policy, db)
		if err != nil {
			log.Fatal(err)
		}
		persist = l.Flush
		log.Printf("append-only file %s (appendfsync %s)", *aofPath, *fsync)
	}

	log.Printf("mini-redis listening on %s", ln.Addr())

	db.StartActiveExpiry(100 * time.Millisecond) // 10 times a second, Redis's default (hz 10)
	log.Fatal(server.Serve(ln, db, persist))
}
