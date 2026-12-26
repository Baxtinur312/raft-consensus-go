# Raft Distributed Consensus Engine (Go)

A complete, zero-dependency implementation of the Raft distributed consensus algorithm (Ongaro & Ousterhout) in pure Go standard library (`main.go` only — no `go.mod` or external dependencies required). Includes a simulated unreliable network layer, durable crash-restart persistence, log compaction with `InstallSnapshot`, and a built-in 6-scenario linearizability & safety verification suite.

## Architecture & Implemented Features

- **Core Raft State Machine**:
  - Persistent state (`currentTerm`, `votedFor`, `log`, `lastIncludedIndex`, `lastIncludedTerm`) serialized atomically via `encoding/gob` into a simulated non-volatile `Persister`.
  - Volatile state (`commitIndex`, `lastApplied`, `nextIndex`, `matchIndex`, Follower / Candidate / Leader transitions).
  - Dedicated `sync.Cond`-driven applier goroutine guaranteeing strictly ordered delivery of snapshots and committed entries without holding the consensus mutex during state machine application.
- **Leader Election (`RequestVote`)**:
  - Randomized election timeouts (140–280 ms) with 35 ms leader heartbeats.
  - Raft §5.4.1 log up-to-date restriction preventing stale nodes from winning elections.
- **Log Replication (`AppendEntries`)**:
  - Fast conflict backtracking using `ConflictTerm` and `ConflictIndex` (Ongaro §5.3) to bypass entire conflicting terms in a single RTT.
  - Figure 8 current-term commit safety rule (leaders only directly commit entries from their own `currentTerm`).
  - Safe reconciliation of delayed/out-of-order RPCs without truncating valid log suffixes.
- **Log Compaction & Snapshotting (`InstallSnapshot`)**:
  - State-machine-triggered `Snapshot(index, data)` truncating compacted log prefixes while retaining a dummy base entry at `log[0]`.
  - Automatic `InstallSnapshot` RPC fallback when a follower's `nextIndex` lags behind the leader's compacted base index, including full durability across node crash/restart.
- **Simulated Unreliable Network (`SimNetwork`)**:
  - Directed connectivity matrix supporting symmetric partitions, asymmetric heals, isolated node disconnects, configurable packet drop rates, and randomized per-hop latency jitter.
  - Wire-level deep copying of RPC payloads and crash/restart lifecycle management.

## Running the Verification Suite

Run directly with Go's race detector enabled (zero external dependencies):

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
  Raft Distributed Consensus Engine (Go stdlib) — Verification & Safety Suite
==============================================================================
[PASS] 1. Initial Leader Election & 5-Node Agreement                    (  0.92s)
       -> elected node 1 (term 1), replicated 20/20 commands identically across 5 nodes
[PASS] 2. Leader Crash, Failover & Recovery                             (  1.01s)
       -> crashed leader 3 (term 1) -> elected node 1 (term 2), restarted node 3 caught up to idx 18
[PASS] 3. Network Partition (3 vs 2) & Conflict Rollback                (  1.30s)
       -> minority [0 1] blocked (5 divergent entries rolled back), majority [2 3 4] elected node 3 (term 2) & converged to idx 16
[PASS] 4. Unreliable Network (20% Drop + Jitter)                        (  2.24s)
       -> 25/25 commands replicated across 5 nodes despite 121/336 RPCs dropped
[PASS] 5. Log Compaction & InstallSnapshot Catch-Up                     (  2.25s)
       -> leader compacted to base=50 (in-mem log len=1); lagged node 0 caught up via 83 InstallSnapshot RPC(s) & survived restart at idx 55
[PASS] 6. Safety Invariants Stress (Election / Log Matching / SM Safety) (  2.02s)
       -> 0 violations across 5 leader terms ([1 3 4 6 7]) and 18 committed entries under 3 leader-isolation rounds + 8% drop
------------------------------------------------------------------------------
Result: 6/6 scenarios passed in 9.99s (Election Safety, Log Matching & State Machine Safety verified)
```

## Safety Invariants Checked Continuously

1. **Election Safety**: At most one leader is ever elected in any given term across the entire run.
2. **Log Matching**: Whenever two nodes' logs share an entry with the same index and term, all preceding entries match identically.
3. **State Machine Safety**: No two nodes ever apply different commands at the same log index, and all converged nodes hold identical key-value state.
