package main

import (
	"flag"
	"io"
	"log"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Jmarquez03/raftkv/kv"
	"github.com/Jmarquez03/raftkv/raft"
)

// These tests run a real 3-node cluster in one process. Every directed edge between two nodes
// goes through its own proxy that the test can cut, like nodelab's edges, so partitions are real
// lost messages. Timing is the production timing (1.5–3 s elections), so each test takes seconds.

func TestMain(m *testing.M) {
	flag.Parse()
	if !testing.Verbose() {
		log.SetOutput(io.Discard) // node logs only with go test -v
	}
	os.Exit(m.Run())
}

var ids = []string{"n1", "n2", "n3"}

type cluster struct {
	t       *testing.T
	nodes   map[string]*raft.Node
	servers map[string]*httptest.Server // client and RPC endpoint of each node
	cut     map[string]*atomic.Bool     // "from__to" → edge partitioned
}

// newCluster starts 3 nodes keeping their state files in dir.
func newCluster(t *testing.T, dir string) *cluster {
	t.Helper()
	c := &cluster{t: t, nodes: map[string]*raft.Node{}, servers: map[string]*httptest.Server{}, cut: map[string]*atomic.Bool{}}
	muxes := map[string]*http.ServeMux{}
	for _, id := range ids {
		muxes[id] = http.NewServeMux()
		c.servers[id] = httptest.NewServer(muxes[id])
	}
	for _, from := range ids {
		peers := map[string]string{}
		for _, to := range ids {
			if from == to {
				continue
			}
			cut := &atomic.Bool{}
			c.cut[from+"__"+to] = cut
			target, _ := url.Parse(c.servers[to].URL)
			proxy := httputil.NewSingleHostReverseProxy(target)
			edge := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if cut.Load() {
					http.Error(w, "partitioned", http.StatusServiceUnavailable) // the RPC is lost
					return
				}
				proxy.ServeHTTP(w, r)
			}))
			t.Cleanup(edge.Close)
			peers[to] = edge.Listener.Addr().String()
		}
		applyCh := make(chan raft.ApplyMsg)
		node := raft.NewNode(from, peers, filepath.Join(dir, from+".json"), applyCh)
		store := kv.New(node, applyCh)
		muxes[from].Handle("/", newMux(node, store)) // the server already exists, so mount the real routes under it
		c.nodes[from] = node
		go node.Run()
	}
	t.Cleanup(c.stop)
	return c
}

// stop shuts the whole cluster down, like killing every process. State files stay.
func (c *cluster) stop() {
	for _, id := range ids {
		c.nodes[id].Stop()
		c.servers[id].Close()
	}
}

// isolate cuts (or heals) every edge into and out of id.
func (c *cluster) isolate(id string, cut bool) {
	for name, edge := range c.cut {
		from, to, _ := strings.Cut(name, "__")
		if from == id || to == id {
			edge.Store(cut)
		}
	}
}

func (c *cluster) waitFor(what string, cond func() bool) {
	c.t.Helper()
	deadline := time.Now().Add(15 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			for _, id := range ids {
				s := c.nodes[id].State()
				terms := []int{}
				for _, e := range s.Log[1:] {
					terms = append(terms, e.Term)
				}
				c.t.Logf("%s: %s term=%d commit=%d applied=%d leader=%q log terms=%v", id, s.Role, s.Term, s.CommitIndex, s.LastApplied, s.LeaderID, terms)
			}
			c.t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(50 * time.Millisecond)
	}
}

// waitLeader waits until some node other than the excluded ones is leader, and returns it.
func (c *cluster) waitLeader(exclude ...string) string {
	c.t.Helper()
	var leader string
	c.waitFor("a leader", func() bool {
		for _, id := range ids {
			if !slices.Contains(exclude, id) && c.nodes[id].State().Role == raft.Leader {
				leader = id
				return true
			}
		}
		return false
	})
	return leader
}

// kv sends one client request to node id and returns the status code and body.
func (c *cluster) kv(method, id, key, value string) (int, string) {
	c.t.Helper()
	req, _ := http.NewRequest(method, c.servers[id].URL+"/kv/"+key, strings.NewReader(value))
	resp, err := (&http.Client{Timeout: 10 * time.Second}).Do(req)
	if err != nil {
		c.t.Fatalf("%s %s on %s: %v", method, key, id, err)
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(resp.Body)
	return resp.StatusCode, strings.TrimSpace(string(body))
}

func (c *cluster) mustPut(id, key, value string) {
	c.t.Helper()
	if code, body := c.kv(http.MethodPut, id, key, value); code != http.StatusOK {
		c.t.Fatalf("PUT %s=%s on %s: %d %s", key, value, id, code, body)
	}
}

func (c *cluster) mustGet(id, key, want string) {
	c.t.Helper()
	if code, body := c.kv(http.MethodGet, id, key, ""); code != http.StatusOK || body != want {
		c.t.Fatalf("GET %s on %s: got %d %q, want 200 %q", key, id, code, body, want)
	}
}

// logsMatch reports whether all nodes have identical logs and each has committed at least minCommit.
// Commit indexes aren't required to be equal: followers learn the commit index a heartbeat later,
// and a new leader can't advance it until an entry from its own term commits (Figure 8).
func (c *cluster) logsMatch(minCommit int) bool {
	first := c.nodes[ids[0]].State()
	for _, id := range ids {
		s := c.nodes[id].State()
		if s.CommitIndex < minCommit || !slices.Equal(s.Log, first.Log) {
			return false
		}
	}
	return true
}

func TestElectsOneStableLeader(t *testing.T) {
	t.Parallel()
	c := newCluster(t, t.TempDir())
	leader := c.waitLeader()
	term := c.nodes[leader].State().Term

	time.Sleep(3 * time.Second) // longer than the max election timeout: heartbeats must keep it stable
	leaders := 0
	for _, id := range ids {
		if c.nodes[id].State().Role == raft.Leader {
			leaders++
		}
	}
	if s := c.nodes[leader].State(); leaders != 1 || s.Role != raft.Leader || s.Term != term {
		t.Fatalf("leadership not stable: %d leaders, %s is %s in term %d (was leader in term %d)", leaders, leader, s.Role, s.Term, term)
	}
}

func TestReplicatesCommitsAndServesKV(t *testing.T) {
	t.Parallel()
	c := newCluster(t, t.TempDir())
	leader := c.waitLeader()

	for _, k := range []string{"a", "b", "c", "d", "e"} {
		c.mustPut(leader, k, "v"+k)
	}
	c.waitFor("identical logs on all nodes", func() bool { return c.logsMatch(5) })
	c.mustGet(leader, "c", "vc")

	if code, _ := c.kv(http.MethodDelete, leader, "c", ""); code != http.StatusOK {
		t.Fatalf("DELETE c: %d", code)
	}
	if code, _ := c.kv(http.MethodGet, leader, "c", ""); code != http.StatusNotFound {
		t.Fatalf("GET deleted key: got %d, want 404", code)
	}

	follower := ids[0]
	if follower == leader {
		follower = ids[1]
	}
	if code, body := c.kv(http.MethodPut, follower, "x", "1"); code != http.StatusMisdirectedRequest || !strings.Contains(body, leader) {
		t.Fatalf("PUT to follower: got %d %q, want 421 naming %s", code, body, leader)
	}
}

func TestFailoverKeepsAcknowledgedWrites(t *testing.T) {
	t.Parallel()
	c := newCluster(t, t.TempDir())
	old := c.waitLeader()
	c.mustPut(old, "a", "1")

	c.isolate(old, true) // to the rest of the cluster, the leader is dead
	next := c.waitLeader(old)
	c.mustGet(next, "a", "1") // acknowledged before the failure, so it must survive
	c.mustPut(next, "b", "2") // and the cluster keeps working with 2 of 3
}

// The old leader is cut off, keeps believing it leads, and accepts a write it can never commit.
// The majority elects a new leader and commits different writes at the same log index.
// After healing, Raft must throw the old leader's entry away and converge on the majority's log.
func TestPartitionedLeaderCannotCommitAndLogsReconcile(t *testing.T) {
	t.Parallel()
	c := newCluster(t, t.TempDir())
	old := c.waitLeader()
	c.mustPut(old, "before", "0")
	c.waitFor("all nodes to commit the first write", func() bool { return c.logsMatch(1) })

	c.isolate(old, true)
	staleCode := make(chan int, 1)
	go func() { code, _ := c.kv(http.MethodPut, old, "stale", "lost"); staleCode <- code }()

	next := c.waitLeader(old)
	c.mustPut(next, "fresh", "1")

	if code := <-staleCode; code != http.StatusServiceUnavailable {
		t.Fatalf("write to partitioned leader: got %d, want 503 (it must never be acknowledged)", code)
	}

	c.isolate(old, false)
	// Don't assume next still leads after the heal: the deposed leader may force one more election.
	// And don't wait for commits here: if that election happens, the new leader commits nothing until
	// an entry from its own term arrives (Figure 8). The GETs below are such entries.
	c.waitFor("old leader to step down and logs to reconcile", func() bool {
		return c.nodes[old].State().Role != raft.Leader && c.logsMatch(0)
	})
	next = c.waitLeader()
	if code, _ := c.kv(http.MethodGet, next, "stale", ""); code != http.StatusNotFound {
		t.Fatalf("GET stale: got %d, want 404 (the uncommitted write must be discarded)", code)
	}
	c.mustGet(next, "fresh", "1")
	c.mustGet(next, "before", "0")
}

func TestFullRestartKeepsData(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	c := newCluster(t, dir)
	leader := c.waitLeader()
	for _, k := range []string{"a", "b", "c"} {
		c.mustPut(leader, k, "v"+k)
	}
	c.waitFor("all nodes to commit", func() bool { return c.logsMatch(3) })
	c.stop() // every node down at once: only the state files survive

	r := newCluster(t, dir)
	leader = r.waitLeader()
	for _, k := range []string{"a", "b", "c"} {
		r.mustGet(leader, k, "v"+k)
	}
}
