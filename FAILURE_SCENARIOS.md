# Verified Failure & Partition Scenarios

All scenarios below run against real Raft node processes and real network/storage state:

1. **Leader Crash & Automatic Election**:
   - Action: `POST /api/nodes/{leader}/stop` (terminates the leader's OS process).
   - Outcome: Surviving 2 nodes detect heartbeat timeout, increment `currentTerm`, elect a new leader with 2/3 votes, and continue committing writes.
2. **Follower Crash & Log Catch-Up**:
   - Action: Stop a follower -> commit new keys -> `POST /api/nodes/{follower}/restart`.
   - Outcome: Majority commits succeed (`quorum_committed`). Restarted process reloads `raft.wal` + `node_state.db`, receives missing entries via `AppendEntries`, and reaches `lag = 0`.
3. **Minority Partition & Split-Brain Prevention**:
   - Action: `POST /api/cluster/partition` with `{"isolate_node_id": "<leader>"}`.
   - Outcome: Isolated leader's outgoing/incoming RPCs drop at the transport layer. Surviving pair elects a new leader in `Term + 1`. Direct writes to the isolated stale leader fail (`409` or `503`), leaving uncommitted entries out of `kv_state`.
4. **Partition Healing & Uncommitted Truncation**:
   - Action: `POST /api/cluster/heal`.
   - Outcome: Isolated stale leader receives `AppendEntries` with higher term, steps down to `follower`, truncates any conflicting uncommitted suffix, and applies the authoritative committed log.
5. **Snapshot Compaction & Lagging Catch-Up**:
   - Action: Isolate follower, commit >= `SNAPSHOT_THRESHOLD` writes (or trigger `POST /api/nodes/{id}/snapshot`), then heal.
   - Outcome: Leader sends `InstallSnapshot` RPC with SHA-256 verified state snapshot; follower restores `snapshot_index` and `kv_state` atomically.
6. **Network Latency & Packet Loss**:
   - Action: `POST /api/cluster/faults` with `{"delay_ms": 800, "packet_loss_pct": 50}`.
   - Outcome: `avg_rpc_latency_ms` and `failed_rpcs` increase in `/api/metrics`; sustained drops trigger re-elections while preserving committed consistency.
