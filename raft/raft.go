package raft

import (
	"bytes"
	"encoding/json"
	"fmt"
	"log"
	"math/rand/v2"
	"net/http"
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

// Node represents a node in the Raft consensus algorithm.
type Node struct {
	mu sync.Mutex
	// Persistent State
	// shortcut: in memory only; save these three fields to disk before replying to RPCs once crash recovery matters (Stage 5)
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
}

func NewNode(nodeID string, peers map[string]string) *Node {
	n := &Node{
		log:        []LogEntry{{Term: 0}}, // dummy entry
		nextIndex:  make(map[string]int),
		matchIndex: make(map[string]int),
		role:       Follower,
		nodeID:     nodeID,
		peers:      peers,
	}
	n.resetElectionTimer()
	return n
}

func (n *Node) Run() {
	for range time.Tick(10 * time.Millisecond) {
		var voteArgs *RequestVoteArgs
		var appendArgs map[string]AppendEntriesArgs
		n.mu.Lock()

		switch {
		case n.role == Leader && time.Since(n.lastHeartbeat) >= 500*time.Millisecond:
			n.lastHeartbeat = time.Now()
			appendArgs = n.heartbeatArgs()
		case n.role != Leader && time.Since(n.lastHeard) >= n.electionTimeout:
			args := n.startElection()
			voteArgs = &args
		}
		n.mu.Unlock()
		if appendArgs != nil {
			n.sendHeartbeats(appendArgs)
		}
		if voteArgs != nil {
			n.requestVotes(*voteArgs)
		}
	}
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
	n.resetElectionTimer()
	if args.PrevLogIndex < 0 || args.PrevLogIndex >= len(n.log) || n.log[args.PrevLogIndex].Term != args.PrevLogTerm {
		return AppendEntriesReply{Term: n.currentTerm, Success: false}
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
	}
}

// must be called with n.mu locked
func (n *Node) startElection() RequestVoteArgs {
	// increment currentTerm, vote for self, become candidate, reset election timer
	n.currentTerm++
	log.Printf("term %d: starting election", n.currentTerm)
	n.votedFor = n.nodeID
	n.role = Candidate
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
		args[peerID] = AppendEntriesArgs{
			Term:         n.currentTerm,
			LeaderID:     n.nodeID,
			PrevLogIndex: n.nextIndex[peerID] - 1,
			PrevLogTerm:  n.log[n.nextIndex[peerID]-1].Term,
			Entries:      nil,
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
				// Update nextIndex and matchIndex for the peer
				n.nextIndex[peerID] = args.PrevLogIndex + len(args.Entries) + 1
				n.matchIndex[peerID] = n.nextIndex[peerID] - 1
			}

		}()
	}
}
