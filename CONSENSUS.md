# Raft Consensus Design & Guarantees

QuorumVault's distributed engine (`backend/app/raft.py`) implements the core Raft consensus protocol across 3 independent nodes (`node-a`, `node-b`, `node-c`) with majority quorum `2`.

## 1. Leader Election Flowchart

```mermaid
flowchart TD
    F["Follower State<br/>(Randomized Timer: 1400ms–2400ms)"] -->|"Receives Valid AppendEntries<br/>from Current/Higher Term Leader"| F
    F -->|"Election Timeout Elapses"| C["Candidate State<br/>term += 1, votedFor = self, persist WAL/SQLite"]
    C -->|"Send RequestVote(term, candidateId, lastLogIndex, lastLogTerm)"| Peers["All Peers via Signed HTTP RPC"]
    Peers -->|"Peer Grants Vote iff:<br/>1. term >= currentTerm<br/>2. votedFor is None or candidateId<br/>3. Candidate log >= Peer log (5.4.1)"| Tally{"Votes >= 2 (Majority)?"}
    Tally -- Yes --> L["Leader State<br/>Initialize nextIndex & matchIndex<br/>Send Immediate Heartbeats"]
    Tally -- "Higher Term Seen" --> StepDown["Step Down to Follower<br/>Update currentTerm, votedFor = None"]
    Tally -- "Split Vote / Timeout" --> F
```

## 2. Log Replication & Commit Workflow

```mermaid
flowchart TD
    W["Client Write (CREATE / UPDATE / DELETE)<br/>+ optional expected_version, expected_term, idempotency_key"] --> CheckL{"Is Leader & Term Valid?"}
    CheckL -- No --> Err409["Reject 409 Conflict (with leader_hint)"]
    CheckL -- Yes --> Idem{"Idempotency Key Cached?"}
    Idem -- Yes --> Replay["Return Cached Committed Result"]
    Idem -- No --> Append["Append Entry to Leader Log & fsync WAL"]
    Append --> Rep["Parallel AppendEntries RPCs to Peers<br/>(or InstallSnapshot if nextIndex <= snapshotIndex)"]
    Rep --> Match{"Peer prevLogIndex/prevLogTerm Matches?"}
    Match -- No --> Backoff["Decrement nextIndex[peer] & Retry"]
    Match -- Yes --> Truncate["Truncate Conflicting Uncommitted Suffix (if any)<br/>Append New Entries, Update matchIndex"]
    Truncate --> Quorum{"Count(matchIndex >= N) >= 2<br/>AND log[N].term == currentTerm?"}
    Quorum -- No --> Err503["Entry Stays Uncommitted -> Return 503 Quorum Unavailable"]
    Quorum -- Yes --> Commit["Advance commitIndex, Apply to KV State Machine<br/>Auto-Compact Snapshot if len(log) >= threshold"]
```

## 3. Partition Recovery & Log Reconciliation Flow

```mermaid
sequenceDiagram
    participant NA as Node A (Isolated Stale Leader, Term 1)
    participant NB as Node B (New Leader, Term 2)
    participant NC as Node C (Follower, Term 2)

    Note over NA,NC: Partition isolates Node A from B and C
    NA->>NA: Attempt write -> only 1/2 ACKs -> entry #2 uncommitted (503)
    NB->>NC: RequestVote(Term 2) -> Vote Granted
    NB->>NC: AppendEntries(idx=2, Term 2, val="v2") -> ACK -> Committed!
    Note over NA,NC: Partition Healed
    NB->>NA: AppendEntries(Term 2, prevLogIndex=2, leaderCommit=2)
    NA->>NA: Sees Term 2 > Term 1 -> Steps down to Follower
    NA->>NA: Log mismatch on uncommitted #2 -> Truncates uncommitted #2
    NB->>NA: AppendEntries(prevLogIndex=1, entry=#2 Term 2) -> ACK -> Applies "v2"
```

## 4. Implemented Properties vs. Scope Boundaries

| Property | Status in QuorumVault |
| --- | --- |
| Persistent `currentTerm` and `votedFor` before RPC replies | Implemented (`raft.wal` + SQLite `WAL`) |
| `RequestVote` §5.4.1 log up-to-date restriction | Implemented |
| `AppendEntries` §5.3 log matching & uncommitted suffix truncation | Implemented |
| Current-term majority commitment rule (§5.4.2) | Implemented |
| Snapshot creation, log compaction & `InstallSnapshot` RPC | Implemented |
| Linearizable reads via leader quorum ReadIndex confirmation | Implemented (`consistency=linearizable`) |
| Dynamic cluster membership changes (`AddServer` / `RemoveServer`) | **Not implemented** (fixed 3-node membership) |
| Multi-node TLS termination built into Python process | **TLS-ready via reverse proxy / HTTPS URLs** (configured via `NODE_URLS` / `PEERS` + `TLS_VERIFY`) |
