package raft

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"log"
	"math/rand/v2"
	"net/http"
	"os"
	"slices"
	"sync"
	"time"
)

// Role represents the role of a node in the Raft consensus algorithm.
type Role string

const (
	Follower  Role = "follower"
	Candidate Role = "candidate"
	Leader    Role = "leader"
)

// Operation represents the type of operation in a command.
type Operation string

const (
	OpPut    Operation = "put"
	OpGet    Operation = "get"
	OpDelete Operation = "delete"
)

// Command represents a command to be executed by the Raft cluster.
type Command struct {
	Operation   Operation `json:"operation"`
	Key         string    `json:"key"`
	Value       string    `json:"value"`
	ClientID    string    `json:"clientID"`
	SequenceNum int       `json:"sequenceNum"`
}

// LogEntry represents an entry in the Raft log.
type LogEntry struct {
	Term    int     `json:"term"`
	Command Command `json:"command"`
}

// ApplyMsg is one committed entry, delivered in log order to whoever applies commands.
type ApplyMsg struct {
	Index   int
	Term    int
	Command Command
}

// RequestVoteArgs represents the arguments for a RequestVote RPC.
type RequestVoteArgs struct {
	Term         int    `json:"term"`
	CandidateID  string `json:"candidateID"`
	LastLogIndex int    `json:"lastLogIndex"`
	LastLogTerm  int    `json:"lastLogTerm"`
}

// RequestVoteReply represents the reply for a RequestVote RPC.
type RequestVoteReply struct {
	Term        int  `json:"term"`
	VoteGranted bool `json:"voteGranted"`
}

// AppendEntriesArgs represents the arguments for an AppendEntries RPC.
type AppendEntriesArgs struct {
	Term         int        `json:"term"`
	LeaderID     string     `json:"leaderID"`
	PrevLogIndex int        `json:"prevLogIndex"`
	PrevLogTerm  int        `json:"prevLogTerm"`
	Entries      []LogEntry `json:"entries"`
	LeaderCommit int        `json:"leaderCommit"`
}

// AppendEntriesReply represents the reply for an AppendEntries RPC.
type AppendEntriesReply struct {
	Term    int  `json:"term"`
	Success bool `json:"success"`
}

// NodeState is a snapshot for debugging and tests.
type NodeState struct {
	ID          string     `json:"id"`
	Term        int        `json:"term"`
	Role        Role       `json:"role"`
	CommitIndex int        `json:"commitIndex"`
	LastApplied int        `json:"lastApplied"`
	Log         []LogEntry `json:"log"`
	LeaderID    string     `json:"leaderID"`
}

// Node represents a node in the Raft consensus algorithm.
type Node struct {
	mu sync.Mutex
	// Persistent State: saved to statePath on every change, before replying to or sending any RPC
	currentTerm int
	// "" means "nobody yet"
	votedFor string
	// log[0] is a dummy entry to make the log 1-indexed
	log []LogEntry
	// Volatile State
	commitIndex int
	lastApplied int
	// Leader State
	nextIndex  map[string]int
	matchIndex map[string]int
	// Node Metadata
	role            Role
	nodeID          string
	peers           map[string]string
	lastHeard       time.Time
	electionTimeout time.Duration
	lastHeartbeat   time.Time
	statePath       string          // file holding currentTerm, votedFor and log
	applyCh         chan<- ApplyMsg //committed entries go here, in order
	leaderID        string          //who we think the leader is' "" if unknown
	stop            chan struct{}   // closed by Stop to end Run
	stopped         bool
}

// persistentState is what goes to disk. Node's fields are lowercase, so JSON can't see them directly.
type persistentState struct {
	CurrentTerm int        `json:"currentTerm"`
	VotedFor    string     `json:"votedFor"`
	Log         []LogEntry `json:"log"`
}

func NewNode(nodeID string, peers map[string]string, statePath string, applyCh chan<- ApplyMsg) *Node {
	n := &Node{
		log:        []LogEntry{{Term: 0}}, // dummy entry; replaced by load() if a state file exists
		nextIndex:  make(map[string]int),
		matchIndex: make(map[string]int),
		role:       Follower,
		nodeID:     nodeID,
		peers:      peers,
		statePath:  statePath,
		applyCh:    applyCh,
		stop:       make(chan struct{}),
	}
	n.load()
	n.resetElectionTimer()
	return n
}

// must be called with n.mu locked, after changing currentTerm, votedFor or log
func (n *Node) persist() {
	if n.stopped {
		return // a stopped node serves no RPCs, and its state directory may already be gone
	}
	data, err := json.Marshal(persistentState{n.currentTerm, n.votedFor, n.log})
	if err != nil {
		log.Fatalf("persist: %v", err)
	}
	// write a temp file, then rename: a kill mid-write can't leave a half-written state file
	// shortcut: no fsync, so this survives a process kill but not a power cut; add f.Sync() if that matters
	tmp := n.statePath + ".tmp"
	if err := os.WriteFile(tmp, data, 0o644); err != nil {
		log.Fatalf("persist: %v", err)
	}
	if err := os.Rename(tmp, n.statePath); err != nil {
		log.Fatalf("persist: %v", err)
	}
}

// load restores saved state; a missing file just means this is the node's first start
func (n *Node) load() {
	data, err := os.ReadFile(n.statePath)
	if errors.Is(err, fs.ErrNotExist) {
		return
	}
	if err != nil {
		log.Fatalf("load: %v", err)
	}
	var s persistentState
	if err := json.Unmarshal(data, &s); err != nil {
		log.Fatalf("load: %v", err)
	}
	n.currentTerm, n.votedFor, n.log = s.CurrentTerm, s.VotedFor, s.Log
	log.Printf("restored term %d, voted for %q, %d entries", n.currentTerm, n.votedFor, len(n.log)-1)
}

// Stop ends Run and stops all further disk writes. Used to shut a node down cleanly in tests.
func (n *Node) Stop() {
	n.mu.Lock()
	defer n.mu.Unlock()
	if !n.stopped {
		n.stopped = true
		close(n.stop)
	}
}

func (n *Node) Run() {
	ticker := time.NewTicker(10 * time.Millisecond)
	defer ticker.Stop()
	for {
		select {
		case <-n.stop:
			return
		case <-ticker.C:
		}
		var voteArgs *RequestVoteArgs
		var appendArgs map[string]AppendEntriesArgs
		var toApply []LogEntry
		var firstIndex int
		n.mu.Lock()

		switch {
		case n.role == Leader && time.Since(n.lastHeartbeat) >= 500*time.Millisecond:
			n.lastHeartbeat = time.Now()
			appendArgs = n.heartbeatArgs()
		case n.role != Leader && time.Since(n.lastHeard) >= n.electionTimeout:
			args := n.startElection()
			voteArgs = &args
		}
		if n.lastApplied < n.commitIndex {
			firstIndex = n.lastApplied + 1
			toApply = slices.Clone(n.log[firstIndex : n.commitIndex+1])
			n.lastApplied = n.commitIndex
		}
		n.mu.Unlock()
		for i, e := range toApply {
			n.applyCh <- ApplyMsg{Index: firstIndex + i, Term: e.Term, Command: e.Command}
		}
		if appendArgs != nil {
			n.sendHeartbeats(appendArgs)
		}
		if voteArgs != nil {
			n.requestVotes(*voteArgs)
		}
	}
}

func (n *Node) State() NodeState {
	n.mu.Lock()
	defer n.mu.Unlock()
	return NodeState{n.nodeID, n.currentTerm, n.role, n.commitIndex, n.lastApplied, slices.Clone(n.log), n.leaderID}
}
func (n *Node) RequestVote(args RequestVoteArgs) RequestVoteReply {
	n.mu.Lock()
	defer n.mu.Unlock()
	if args.Term > n.currentTerm {
		n.stepDown(args.Term)
	}
	if args.Term < n.currentTerm {
		return RequestVoteReply{Term: n.currentTerm, VoteGranted: false}
	}
	lastTerm := n.log[len(n.log)-1].Term
	canVote := n.votedFor == "" || n.votedFor == args.CandidateID
	upToDate := args.LastLogTerm > lastTerm ||
		(args.LastLogTerm == lastTerm && args.LastLogIndex >= len(n.log)-1)
	if canVote && upToDate {
		n.votedFor = args.CandidateID
		n.persist()
		log.Printf("term %d: voted for %s", n.currentTerm, args.CandidateID)
		n.resetElectionTimer()
		return RequestVoteReply{Term: n.currentTerm, VoteGranted: true}
	}
	return RequestVoteReply{Term: n.currentTerm, VoteGranted: false}
}

var httpClient = &http.Client{Timeout: 400 * time.Millisecond}

// call POSTs args as JSON to http://addr+path and decodes the JSON response into reply.
func (n *Node) call(addr, path string, args, reply any) error {
	data, err := json.Marshal(args)
	if err != nil {
		return err
	}
	resp, err := httpClient.Post("http://"+addr+path, "application/json", bytes.NewReader(data))
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("%s%s: %s", addr, path, resp.Status)
	}
	return json.NewDecoder(resp.Body).Decode(reply)
}

func (n *Node) requestVotes(args RequestVoteArgs) {
	votes := 1 // vote for self
	majority := (len(n.peers)+1)/2 + 1
	for peerID, addr := range n.peers {
		go func() {
			var reply RequestVoteReply
			if err := n.call(addr, "/raft/vote", args, &reply); err != nil {
				return
			}
			n.mu.Lock()
			defer n.mu.Unlock()
			// reply.term > n.currentTerm: step down to follower
			if reply.Term > n.currentTerm {
				n.stepDown(reply.Term)
				return
			}
			// stale: not Candidate anymore, or currentTerm != args.Term -> return
			if n.role != Candidate || n.currentTerm != args.Term {
				return
			}
			// Granted vote: increment votes, check if majority reached
			if !reply.VoteGranted {
				return
			}
			votes++
			log.Printf("term %d: received vote from %s (%d/%d) votes", n.currentTerm, peerID, votes, majority)
			if votes >= majority {
				n.becomeLeader()
			}
		}()
	}
}
func (n *Node) AppendEntries(args AppendEntriesArgs) AppendEntriesReply {
	n.mu.Lock()
	defer n.mu.Unlock()
	if args.Term > n.currentTerm {
		n.stepDown(args.Term)
	}
	if args.Term < n.currentTerm {
		return AppendEntriesReply{Term: n.currentTerm, Success: false}
	}
	n.role = Follower
	n.leaderID = args.LeaderID
	n.resetElectionTimer()
	if args.PrevLogIndex < 0 || args.PrevLogIndex >= len(n.log) || n.log[args.PrevLogIndex].Term != args.PrevLogTerm {
		return AppendEntriesReply{Term: n.currentTerm, Success: false}
	}
	// Entry i belongs at index PrevLogIndex+1+i
	for i := range args.Entries {
		index := args.PrevLogIndex + 1 + i
		if index >= len(n.log) {
			//Past the end: append this entry and everything after it
			n.log = append(n.log, args.Entries[i:]...)
			n.persist()
			log.Printf("term %d: appended %d entries from %s, last index %d", n.currentTerm, len(args.Entries)-i, args.LeaderID, len(n.log)-1)
			break
		}
		if n.log[index].Term != args.Entries[i].Term {
			// This is a conflict: our entry here came from a different leader. Drop it and evrything after, take the leader's
			if index <= n.commitIndex {
				log.Fatalf("bug: truncating committed entry %d (commitIndex %d)", index, n.commitIndex)
			}
			n.log = append(n.log[:index], args.Entries[i:]...)
			n.persist()
			log.Printf("term %d: conflict at index %d, replaced with %d entries from %s", n.currentTerm, index, len(args.Entries)-i, args.LeaderID)
			break
		}
	}
	// Rule 5: commit up to what the leader committed, but only as far as this request proved our log matches
	if c := min(args.LeaderCommit, args.PrevLogIndex+len(args.Entries)); c > n.commitIndex {
		n.commitIndex = c
	}
	return AppendEntriesReply{Term: n.currentTerm, Success: true}
}

// must be called with n.mu locked
func (n *Node) stepDown(term int) {
	if term > n.currentTerm {
		log.Printf("term %d: stepping down to follower, saw term %d", n.currentTerm, term)
		n.currentTerm = term
		n.role = Follower
		n.votedFor = ""
		n.leaderID = ""
		n.persist()
	}
}

// must be called with n.mu locked
func (n *Node) startElection() RequestVoteArgs {
	// increment currentTerm, vote for self, become candidate, reset election timer
	n.currentTerm++
	log.Printf("term %d: starting election", n.currentTerm)
	n.votedFor = n.nodeID
	n.role = Candidate
	n.leaderID = ""
	n.persist() // before the vote requests go out
	n.resetElectionTimer()
	requestVote := RequestVoteArgs{
		Term:         n.currentTerm,
		CandidateID:  n.nodeID,
		LastLogIndex: len(n.log) - 1,
		LastLogTerm:  n.log[len(n.log)-1].Term,
	}
	return requestVote
}

// must be called with n.mu locked
func (n *Node) resetElectionTimer() {
	n.lastHeard = time.Now()
	n.electionTimeout = rand.N(1500*time.Millisecond) + 1500*time.Millisecond
}

// must be called with n.mu locked
func (n *Node) becomeLeader() {
	n.role = Leader
	n.leaderID = n.nodeID
	for peerID := range n.peers {
		n.nextIndex[peerID] = len(n.log)
		n.matchIndex[peerID] = 0
	}
	log.Printf("term %d: became leader", n.currentTerm)
	// zero time: the next tick sends heartbeats immediately
	n.lastHeartbeat = time.Time{}
}

// must be called with n.mu locked
func (n *Node) heartbeatArgs() map[string]AppendEntriesArgs {
	args := make(map[string]AppendEntriesArgs)
	for peerID := range n.peers {
		next := n.nextIndex[peerID]
		args[peerID] = AppendEntriesArgs{
			Term:         n.currentTerm,
			LeaderID:     n.nodeID,
			PrevLogIndex: n.nextIndex[peerID] - 1,
			PrevLogTerm:  n.log[n.nextIndex[peerID]-1].Term,
			Entries:      slices.Clone(n.log[next:]),
			LeaderCommit: n.commitIndex,
		}
	}
	return args
}

func (n *Node) sendHeartbeats(appendArgs map[string]AppendEntriesArgs) {
	for peerID, args := range appendArgs {
		go func() {
			var reply AppendEntriesReply
			if err := n.call(n.peers[peerID], "/raft/append", args, &reply); err != nil {
				return
			}
			n.mu.Lock()
			defer n.mu.Unlock()
			// 1. higher term → stepDown, return
			if reply.Term > n.currentTerm {
				n.stepDown(reply.Term)
				return
			}
			// 2. stale: not Leader, or currentTerm != args.Term → return
			if n.role != Leader || n.currentTerm != args.Term {
				return
			}
			// 3. Stage 2: handle reply.Success here
			if reply.Success {
				match := args.PrevLogIndex + len(args.Entries)
				if match > n.matchIndex[peerID] {
					n.matchIndex[peerID] = match
					n.nextIndex[peerID] = match + 1
					n.advanceCommit()
				}
			} else {
				// Follower's log doesn't match at PrevLogIndex: retry one entry earlier, never below 1
				n.nextIndex[peerID] = max(1, min(n.nextIndex[peerID], args.PrevLogIndex))
				n.lastHeartbeat = time.Time{} // retry on the next tick instead of waiting 500 ms
			}
		}()
	}
}

// Must be called with n.mu locked
// advanceCommit sets commitIndex to the highest N that a majority has and that is from the current term.
func (n *Node) advanceCommit() {
	majority := (len(n.peers)+1)/2 + 1
	for N := len(n.log) - 1; N > n.commitIndex; N-- {
		if n.log[N].Term != n.currentTerm {
			//Figure 8: never commit an older term entry by counting replicas
			//Terms only grow along the log, so everything below N is older too. Stop here
			break
		}
		count := 1 //The leader has every entry in its own log
		for _, m := range n.matchIndex {
			if m >= N {
				count++
			}
		}
		if count >= majority {
			n.commitIndex = N
			log.Printf("term %d: committed through index %d", n.currentTerm, N)
			return
		}
	}
}

// Submit appends cmd to the leader's log; it does not wait for commit.
func (n *Node) Submit(cmd Command) (index, term int, isLeader bool) {
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.role != Leader {
		return 0, n.currentTerm, false
	}
	n.log = append(n.log, LogEntry{Term: n.currentTerm, Command: cmd})
	n.persist() // the leader counts itself toward the commit majority, so its copy must survive a crash
	n.lastHeartbeat = time.Time{}
	return len(n.log) - 1, n.currentTerm, true
}
