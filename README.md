# raftkv

A replicated key-value store in Go, built from scratch on the [Raft consensus algorithm](https://raft.github.io/raft.pdf). Three nodes agree on every write, so the store keeps working, and keeps every acknowledged write, when the leader crashes or the network splits.

No Raft libraries: elections, log replication, commit rules and persistence are all in [`raft/raft.go`](raft/raft.go), about 500 lines.

![Three raftkv nodes in nodelab. The leader, n2, is killed: its ring turns red and dashed, calls to it fail, and n1 takes over as leader in term 2.](docs/leader-kill.gif)

Three raftkv processes running in [nodelab](https://github.com/Jmarquez03/nodelab), with a script writing a key every 100 ms. Four seconds in, I kill the leader, n2. In this run, n1 won the election for term 2 1.85 s later. The first write after the kill was acknowledged 1.98 s after it. The script got 94 acknowledgements and read all 94 keys back from the new leader.

## What it does

- **Leader election** (§5.2): randomized timeouts, majority votes, and the up-to-date log check, so only a node holding every committed entry can win.
- **Log replication** (§5.3): the leader sends entries in heartbeats. Followers check consistency and truncate only on a real conflict, and the leader backs off `nextIndex` until the logs agree.
- **Safe commits** (§5.4.2): an entry commits once a majority stores it, and only entries from the leader's current term are counted (the Figure 8 rule).
- **Persistence:** term, vote and log are written to disk before every reply, via write-then-rename so a crash mid-write can't corrupt them.
- **Linearizable KV service:** `PUT`, `GET` and `DELETE` on `/kv/{key}`. The leader replies only after the command is committed and applied. Reads go through the log too, so a partitioned old leader can't serve stale data. Each request checks the term of the entry applied at its index, so a write lost to a leadership change is never acknowledged.

## Try it

Needs Go 1.27+. Each node reads its ID, listen address and peers from environment variables. That's the contract of [nodelab](https://github.com/Jmarquez03/nodelab), a lab I built for running and breaking distributed systems locally: every edge between nodes is a proxy you can partition, slow down or make lossy.

```powershell
go build -o raftkv.exe .
```

**With nodelab** (Windows, PowerShell), with `nodelab server` running and the lab stopped:

```powershell
powershell -ExecutionPolicy Bypass -File .\cluster.ps1   # adds nodes n1..n3 and all 6 edges
Invoke-RestMethod -Method Post -Uri http://127.0.0.1:7070/api/start
```

Then kill nodes and partition edges from the UI at http://127.0.0.1:7070.

**The demo:** `demo.ps1` writes 200 keys, follows the leader across failovers, then reads every acknowledged key back. Kill the leader while it runs. It ends with `acknowledged: 200, lost: 0`.

**Talking to a node** (any node's port; followers answer `421` with the leader's ID):

```powershell
Invoke-RestMethod -Method Put -Uri http://127.0.0.1:<port>/kv/a -Body "1"
Invoke-RestMethod http://127.0.0.1:<port>/kv/a
Invoke-RestMethod -Method Delete -Uri http://127.0.0.1:<port>/kv/a
Invoke-RestMethod http://127.0.0.1:<port>/raft/state    # term, role, commit index, log
```

## Tests

```powershell
go test ./...         # about 10 seconds
go test -race ./...
```

[`cluster_test.go`](cluster_test.go) runs real 3-node clusters in one process. Every directed edge goes through its own proxy that a test can cut, so partitions are real lost messages, not mocks. The tests cover:

- exactly one leader, stable across heartbeats
- replication, commit, and KV semantics, including the redirect from followers
- failover: writes acknowledged before the leader dies survive it
- **a partitioned leader**: it accepts a write it can never commit, the client never gets a success, and after healing that entry is discarded and every log converges on the majority's
- a full restart of all nodes keeps every value

## Layout

| Path | What |
|---|---|
| `raft/raft.go` | The Raft node: state, RPC handlers, election and heartbeat loop, persistence |
| `kv/kv.go` | The KV state machine. Applies committed commands and wakes the waiting request |
| `main.go` | Reads the nodelab environment variables, wires Raft to KV, serves HTTP |
| `cluster_test.go` | In-process cluster tests with partitionable edges |
| `cluster.ps1`, `demo.ps1` | nodelab setup and the failover demo |

## Known limitations

This is a learning implementation, and it's honest about where it stops:

- **No snapshots:** the log grows forever and is rewritten in full on every save.
- **No duplicate detection:** a client that retries after a timeout can apply the same command twice. That's harmless for `PUT` and `DELETE`, but it would matter for non-idempotent operations. The `ClientID` and `SequenceNum` fields are there for it.
- **No no-op on election:** a new leader commits nothing from earlier terms until a client sends a request.
- **No fsync:** state survives a process kill, not a power cut.
- **Fixed membership:** the 3 nodes are set at startup.
