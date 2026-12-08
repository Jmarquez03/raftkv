package main

import (
	"fmt"
	"log"
	"net/http"
	"os"
	"strings"
	"time"
)

func main() {
	// The ID of the node we are initializing
	id := os.Getenv("NODELAB_NODE_ID")
	// The port we are initializing
	listen := os.Getenv("NODELAB_LISTEN")
	// Check if port and ID have been initialized
	if id == "" || listen == "" {
		log.Fatal("NODELAB_NODE_ID and NODELAB_LISTEN must be set (nodelab sets them for you)")
	}
	log.SetPrefix("[" + id + "] ")
	peers := parsePeers(os.Getenv("NODELAB_PEERS"))
	log.Printf("listening on %s, peers: %v", listen, peers)
	mux := http.NewServeMux()
	mux.HandleFunc("GET /ping", func(w http.ResponseWriter, r *http.Request) {
		fmt.Fprintf(w, "pong from %s\n", id)
	})
	go pingPeers(peers)
	log.Fatal(http.ListenAndServe(listen, mux))
}

func parsePeers(s string) map[string]string {
	peers := make(map[string]string)
	for _, kv := range strings.Split(s, ",") {
		if id, addr, ok := strings.Cut(kv, "="); ok {
			peers[id] = addr
		}
	}
	return peers
}
func pingPeers(peers map[string]string) {
	client := &http.Client{Timeout: time.Second}
	for range time.Tick(time.Second * 2) {
		for id, addr := range peers {
			resp, err := client.Get("http://" + addr + "/ping")
			if err != nil {
				log.Printf("ping %s failed: %v", id, err)
				continue
			}
			resp.Body.Close()
		}
	}
}
