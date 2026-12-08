// Command mini-redis runs a small Redis-compatible server.
package main

import (
	"flag"
	"log"
	"net"

	"github.com/Yashvardhan0505/mini-redis/internal/server"
	"github.com/Yashvardhan0505/mini-redis/internal/store"
)

func main() {
	// Localhost only by default: there is no password, so opening it to the network
	// must be a choice (-addr :6379), like Redis's protected mode.
	addr := flag.String("addr", "127.0.0.1:6379", "address to listen on")
	flag.Parse()

	ln, err := net.Listen("tcp", *addr)
	if err != nil {
		log.Fatal(err)
	}
	log.Printf("mini-redis listening on %s", ln.Addr())
	log.Fatal(server.Serve(ln, store.New()))
}
