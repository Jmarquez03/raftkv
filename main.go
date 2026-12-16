package main

import (
	"encoding/json"
	"log"
	"net/http"
	"os"
	"path/filepath"
	"strings"

	"github.com/Jmarquez03/raftkv/kv"
	"github.com/Jmarquez03/raftkv/raft"
)

func main() {
	id := os.Getenv("NODELAB_NODE_ID")
	listen := os.Getenv("NODELAB_LISTEN")
	if id == "" || listen == "" {
		log.Fatal("NODELAB_NODE_ID and NODELAB_LISTEN must be set (nodelab sets them for you)")
	}
	log.SetPrefix("[" + id + "] ")
	peers := parsePeers(os.Getenv("NODELAB_PEERS"))
	log.Printf("listening on %s, peers: %v", listen, peers)
	exe, err := os.Executable()
	if err != nil {
		log.Fatal(err)
	}
	dataDir := filepath.Join(filepath.Dir(exe), "data")
	if err := os.MkdirAll(dataDir, 0o755); err != nil {
		log.Fatal(err)
	}
	applyCh := make(chan raft.ApplyMsg)
	node := raft.NewNode(id, peers, filepath.Join(dataDir, id+".json"), applyCh)
	store := kv.New(node, applyCh)
	go node.Run()
	log.Fatal(http.ListenAndServe(listen, newMux(node, store)))
}

// newMux registers the Raft RPC, debug and KV routes. The tests serve the same routes.
func newMux(node *raft.Node, store *kv.Store) *http.ServeMux {
	mux := http.NewServeMux()
	mux.HandleFunc("POST /raft/vote", handle(node.RequestVote))
	mux.HandleFunc("POST /raft/append", handle(node.AppendEntries))
	mux.HandleFunc("POST /raft/submit", handle(func(cmd raft.Command) submitReply {
		index, term, isLeader := node.Submit(cmd)
		return submitReply{index, term, isLeader}
	}))
	mux.HandleFunc("GET /raft/state", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(node.State())
	})
	mux.HandleFunc("PUT /kv/{key}", store.Handle(raft.OpPut))
	mux.HandleFunc("GET /kv/{key}", store.Handle(raft.OpGet))
	mux.HandleFunc("DELETE /kv/{key}", store.Handle(raft.OpDelete))
	return mux
}

// handle turns a Raft RPC method into an HTTP handler: JSON args in, JSON reply out.
func handle[A, R any](rpc func(A) R) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		var args A
		if err := json.NewDecoder(r.Body).Decode(&args); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(rpc(args))
	}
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

type submitReply struct {
	Index    int  `json:"index"`
	Term     int  `json:"term"`
	IsLeader bool `json:"isLeader"`
}
