# Raft Distributed Consensus Engine (Go)

A zero-dependency implementation of the Raft distributed consensus algorithm (Ongaro and Ousterhout) written using only the Go standard library (`main.go` only, with no `go.mod` or external packages). It includes a simulated unreliable network layer, durable crash-restart persistence, Pre-Vote election protection, linearizable `ReadIndex` quorum reads, log compaction via `InstallSnapshot`, and a 7-scenario linearizability and safety verification suite.

## Architecture and Features

- **Core Raft State Machine**:
  - Persistent state (`currentTerm`, `votedFor`, `log`, `lastIncludedIndex`, `lastIncludedTerm`) serialized atomically with `encoding/gob` into a simulated non-volatile `Persister`.
  - Volatile state (`commitIndex`, `lastApplied`, `nextIndex`, `matchIndex`, Follower / Candidate / Leader transitions) with a `sync.Cond`-driven applier goroutine delivering snapshots and committed entries in strict index order without holding the consensus mutex during state machine application.
- **Pre-Vote Protocol (Ongaro PhD §9.6) and Leader Election (`RequestVote`)**:
  - Randomized election timeouts (140 to 280 ms) with 35 ms leader heartbeats and a 110 ms active-leader lease window.
  - Before incrementing `currentTerm` or transitioning to Candidate, timed-out followers send side-effect-free `PreVote` RPCs (`NextTerm = currentTerm + 1`) and only begin a real election if a majority confirms no live leader has been heard from and the sender's log is up to date (Raft §5.4.1). Partitioned minority nodes cannot inflate terms or disrupt a healthy leader upon reconnection.
- **Linearizable Quorum Reads (`ReadIndex`, Raft PhD §6.4)**:
  - The leader records its current `commitIndex`, verifies leadership with a quorum heartbeat round without appending a log entry, waits until `lastApplied >= readIndex`, and serves a guaranteed linearizable read.
  - Partitioned or deposed leaders fail quorum confirmation and reject stale reads immediately.
- **Log Replication (`AppendEntries`)**:
  - Fast conflict backtracking with `ConflictTerm` and `ConflictIndex` (Ongaro §5.3) to bypass entire conflicting terms in a single RTT.
  - Figure 8 current-term commit safety rule ensuring leaders only directly commit entries from their own `currentTerm`.
  - Safe reconciliation of delayed or out-of-order RPCs without truncating valid log suffixes.
- **Log Compaction and Snapshotting (`InstallSnapshot`)**:
  - State-machine-triggered `Snapshot(index, data)` truncates compacted prefixes while retaining a dummy base entry at `log[0]`.
  - Automatic `InstallSnapshot` RPC fallback when a follower's `nextIndex` falls behind the leader's compacted base index, with full durability across node crash and restart.
- **Simulated Unreliable Network (`SimNetwork`)**:
  - Directed connectivity matrix supporting symmetric partitions, asymmetric heals, isolated node disconnects, configurable packet drop rates, randomized per-hop latency jitter, and wire-level payload deep copying.

## Running the Verification Suite

Run with Go's race detector enabled:

```bash
go run -race main.go
```

Or without the race detector:

```bash
go run main.go
```

## Verified Test Output (`go run -race main.go`)

```text
==============================================================================
  Raft Distributed Consensus Engine (Go stdlib) - Verification & Safety Suite
==============================================================================
[PASS] 1. Initial Leader Election & 5-Node Agreement                    (  0.91s)
       -> elected node 1 (term 1), replicated 20/20 commands identically across 5 nodes
[PASS] 2. Leader Crash, Failover & Recovery                             (  1.02s)
       -> crashed leader 3 (term 1) -> elected node 1 (term 2), restarted node 3 caught up to idx 18
[PASS] 3. Network Partition (3 vs 2) & Conflict Rollback                (  1.33s)
       -> minority [0 1] blocked (5 divergent entries rolled back), majority [2 3 4] elected node 3 (term 2) & converged to idx 16
[PASS] 4. Unreliable Network (20% Drop + Jitter)                        (  2.13s)
       -> 25/25 commands replicated across 5 nodes despite 126/328 RPCs dropped
[PASS] 5. Log Compaction & InstallSnapshot Catch-Up                     (  2.18s)
       -> leader compacted to base=50 (in-mem log len=1); lagged node 0 caught up via 82 InstallSnapshot RPC(s) & survived restart at idx 55
[PASS] 6. Safety Invariants Stress (Election / Log Matching / SM Safety) (  1.83s)
       -> 0 violations across 4 leader terms ([1 2 3 4]) and 18 committed entries under 3 leader-isolation rounds + 8% drop
[PASS] 7. Pre-Vote Non-Disruption & Linearizable ReadIndex              (  1.80s)
       -> Pre-Vote kept isolated node 3 at term 1 (0 disruption, 20 PreVote RPCs); ReadIndex served v1@idx=9 & v2@idx=10 (0 log appends) on leader 0 (term 2) and rejected stale read on deposed leader 2
------------------------------------------------------------------------------
Result: 7/7 scenarios passed in 11.54s (Election Safety, Log Matching & State Machine Safety verified)
```

## Safety Invariants Checked Continuously

1. **Election Safety**: At most one leader is ever elected in any given term across the entire run.
2. **Log Matching**: Whenever two nodes' logs share an entry with the same index and term, all preceding entries match identically.
3. **State Machine Safety**: No two nodes ever apply different commands at the same log index, and all converged nodes hold identical key-value state.
4. **Linearizable Reads**: `ReadIndex` confirms quorum leadership before serving reads, blocking stale reads from partitioned leaders without writing to the Raft log.
