package kv

import (
	"errors"
	"fmt"
	"io"
	"net/http"
	"sync"
	"time"

	"github.com/Jmarquez03/raftkv/raft"
)

var (
	ErrNotLeader      = errors.New("not leader")
	ErrLostLeadership = errors.New("lost leadership before commit, retry")
	ErrTimeout        = errors.New("not committed in time, outcome unknown, retry")
)

type result struct {
	term  int // term of the entry that actually got applied at our index
	value string
	found bool
}

// Store is the replicated key-value map. Every node applies every committed command;
// only the leader has waiters, for the requests it accepted.
type Store struct {
	node    *raft.Node
	mu      sync.Mutex
	data    map[string]string
	waiters map[int]chan result // log index → the request waiting for it
}

func New(node *raft.Node, applyCh <-chan raft.ApplyMsg) *Store {
	s := &Store{node: node, data: map[string]string{}, waiters: map[int]chan result{}}
	go s.applyLoop(applyCh)
	return s
}

func (s *Store) applyLoop(applyCh <-chan raft.ApplyMsg) {
	for msg := range applyCh {
		s.mu.Lock()
		cmd := msg.Command
		switch cmd.Operation {
		case raft.OpPut:
			s.data[cmd.Key] = cmd.Value
		case raft.OpDelete:
			delete(s.data, cmd.Key)
		}
		value, found := s.data[cmd.Key]
		if ch, ok := s.waiters[msg.Index]; ok {
			ch <- result{msg.Term, value, found} // buffered, never blocks
			delete(s.waiters, msg.Index)
		}
		s.mu.Unlock()
	}
}

// Do submits cmd and waits until it is applied.
func (s *Store) Do(cmd raft.Command) (result, error) {
	// hold s.mu across Submit + register so applyLoop can't apply our index before the waiter exists
	s.mu.Lock()
	index, term, isLeader := s.node.Submit(cmd)
	if !isLeader {
		s.mu.Unlock()
		return result{}, ErrNotLeader
	}
	ch := make(chan result, 1)
	s.waiters[index] = ch
	s.mu.Unlock()

	select {
	case r := <-ch:
		if r.term != term {
			return result{}, ErrLostLeadership // a different leader's entry won this index
		}
		return r, nil
	case <-time.After(3 * time.Second): // longer than an election, so a healthy cluster always answers
		s.mu.Lock()
		delete(s.waiters, index)
		s.mu.Unlock()
		return result{}, ErrTimeout
	}
}

// Handle serves PUT, GET and DELETE on /kv/{key}. PUT takes the value as the raw request body.
func (s *Store) Handle(op raft.Operation) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		cmd := raft.Command{Operation: op, Key: r.PathValue("key")}
		if op == raft.OpPut {
			body, err := io.ReadAll(io.LimitReader(r.Body, 1<<20))
			if err != nil {
				http.Error(w, err.Error(), http.StatusBadRequest)
				return
			}
			cmd.Value = string(body)
		}
		res, err := s.Do(cmd)
		switch {
		case errors.Is(err, ErrNotLeader):
			w.Header().Set("X-Raft-Leader", s.node.State().LeaderID)
			http.Error(w, "not leader, try "+s.node.State().LeaderID, http.StatusMisdirectedRequest)
		case err != nil:
			http.Error(w, err.Error(), http.StatusServiceUnavailable)
		case op == raft.OpGet && !res.found:
			http.Error(w, "not found", http.StatusNotFound)
		default:
			fmt.Fprint(w, res.value)
		}
	}
}
