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
	addr := flag.String("addr", ":6379", "address to listen on")
	flag.Parse()

	ln, err := net.Listen("tcp", *addr)
	if err != nil {
		log.Fatal(err)
	}
	log.Printf("mini-redis listening on %s", ln.Addr())
	log.Fatal(server.Serve(ln, store.New()))
}
