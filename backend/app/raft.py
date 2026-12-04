"""Genuine async Raft consensus node implementation with durable storage,
real HTTP/JSON RPC transport, randomized election timeouts, log matching,
majority commitment, snapshots, and linearizable reads.
"""

from __future__ import annotations

import asyncio
import copy
import json
import random
import time
from datetime import datetime, timezone
from typing import Any, Dict, List, Literal, Optional, Set, Tuple

import httpx

from .config import Settings
from .node_storage import DurableNodeStorage
from .security import configure_structured_logging, sign_internal_request


RoleLiteral = Literal["follower", "candidate", "leader"]


def _utc_now() -> str:
    return datetime.now(timezone.utc).isoformat()


class RaftError(Exception):
    def __init__(self, status_code: int, message: str, leader_hint: Optional[str] = None) -> None:
        super().__init__(message)
        self.status_code = status_code
        self.message = message
        self.leader_hint = leader_hint


class RaftNode:
    """Single Raft consensus node communicating with peers over real HTTP RPCs."""

    def __init__(
        self,
        node_id: str,
        peers: Dict[str, str],
        storage: DurableNodeStorage,
        settings: Settings,
        transport: Optional[httpx.AsyncBaseTransport] = None,
    ) -> None:
        self.node_id = node_id
        self.peers = {k: v for k, v in peers.items() if k != node_id}
        self.all_node_ids = sorted([node_id] + list(self.peers.keys()))
        self.quorum_size = (len(self.all_node_ids) // 2) + 1
        self.storage = storage
        self.settings = settings
        self.transport = transport
        self.logger = configure_structured_logging(f"raft.{node_id}")

        self._lock = asyncio.Lock()
        self._state_changed_event = asyncio.Event()
        self._stop_event = asyncio.Event()
        self._tasks: List[asyncio.Task[Any]] = []
        self._http_client: Optional[httpx.AsyncClient] = None

        # Persistent Raft state (reloaded from durable WAL/SQLite)
        self.current_term: int = 0
        self.voted_for: Optional[str] = None
        self.log: List[Dict[str, Any]] = []  # Entries strictly > snapshot_index
        self.snapshot_index: int = 0
        self.snapshot_term: int = 0

        # Volatile Raft state
        self.role: RoleLiteral = "follower"
        self.leader_id: Optional[str] = None
        self.commit_index: int = 0
        self.last_applied: int = 0
        self.kv_state: Dict[str, Dict[str, Any]] = {}
        self.idempotency_cache: Dict[str, Dict[str, Any]] = {}

        # Leader volatile state
        self.next_index: Dict[str, int] = {}
        self.match_index: Dict[str, int] = {}

        # Real network-layer fault injection (partitions, latency, drops)
        self.blocked_peers: Set[str] = set()
        self.network_delay_ms: int = 0
        self.packet_loss_pct: float = 0.0

        # Election timer & operational observability
        self._last_leader_contact = time.monotonic()
        self._election_deadline = self._next_election_deadline()
        self.last_heartbeat_at: Optional[str] = None
        self.election_count: int = 0
        self.failed_rpcs: int = 0
        self.total_rpcs: int = 0
        self.rpc_latencies_ms: List[float] = []
        self.peer_reachability: Dict[str, bool] = {p: True for p in self.peers}

        self._restore_from_disk()

    # ------------------------------------------------------------------
    # Startup Recovery & Storage Replay
    # ------------------------------------------------------------------
    def _restore_from_disk(self) -> None:
        state = self.storage.load_state()
        meta = state["meta"]
        self.current_term = int(meta["current_term"])
        self.voted_for = meta["voted_for"]
        self.snapshot_index = int(meta["snapshot_index"])
        self.snapshot_term = int(meta["snapshot_term"])
        self.commit_index = int(meta["commit_index"])
        self.last_applied = int(meta["last_applied"])
        self.log = state["log"]
        self.kv_state = state["kv_state"]
        self.idempotency_cache = state["idempotency_cache"]

        # Replay any committed but unapplied log entries onto KV state machine
        if self.commit_index > self.last_applied:
            self._apply_committed_entries_sync()

        self.storage.append_event(
            timestamp=_utc_now(),
            category="node_started",
            description=(
                f"{self.node_id} recovered from durable storage "
                f"(term={self.current_term}, commit_index={self.commit_index}, "
                f"snapshot_index={self.snapshot_index}, log_len={len(self.log)})."
            ),
            term=self.current_term,
            log_index=self.commit_index,
        )

    def _next_election_deadline(self) -> float:
        low = self.settings.election_timeout_min_ms / 1000.0
        high = max(low + 0.2, self.settings.election_timeout_max_ms / 1000.0)
        return time.monotonic() + random.uniform(low, high)

    def _reset_election_timer(self) -> None:
        self._last_leader_contact = time.monotonic()
        self._election_deadline = self._next_election_deadline()

    # ------------------------------------------------------------------
    # Log Indexing Helpers (aware of Snapshot Anchor)
    # ------------------------------------------------------------------
    def last_log_index(self) -> int:
        if self.log:
            return int(self.log[-1]["index"])
        return self.snapshot_index

    def last_log_term(self) -> int:
        if self.log:
            return int(self.log[-1]["term"])
        return self.snapshot_term

    def term_at(self, index: int) -> Optional[int]:
        if index == 0:
            return 0
        if index == self.snapshot_index:
            return self.snapshot_term
        if index < self.snapshot_index:
            return None
        offset = index - self.snapshot_index - 1
        if 0 <= offset < len(self.log):
            return int(self.log[offset]["term"])
        return None

    def entry_at(self, index: int) -> Optional[Dict[str, Any]]:
        if index <= self.snapshot_index:
            return None
        offset = index - self.snapshot_index - 1
        if 0 <= offset < len(self.log):
            return self.log[offset]
        return None

    def _apply_committed_entries_sync(self) -> None:
        idem_records: List[Tuple[str, int, Dict[str, Any], str]] = []
        while self.last_applied < self.commit_index:
            next_idx = self.last_applied + 1
            entry = self.entry_at(next_idx)
            if entry is None:
                # Covered by snapshot
                self.last_applied = next_idx
                continue

            cmd = entry["command_type"]
            key = entry["key"]
            if cmd == "DELETE":
                self.kv_state.pop(key, None)
            elif cmd in ("CREATE", "UPDATE"):
                self.kv_state[key] = {
                    "key": key,
                    "value": entry["value"] if entry["value"] is not None else "",
                    "version": entry["version"],
                    "commit_index": entry["index"],
                    "term": entry["term"],
                    "updated_at": entry["timestamp"],
                    "updated_by_node": self.leader_id or self.node_id,
                    "is_demo": bool(entry.get("is_demo", False)),
                }

            if entry.get("idempotency_key"):
                resp_obj = {
                    "key": key,
                    "operation": cmd,
                    "value": entry.get("value") if cmd != "DELETE" else None,
                    "version": entry["version"],
                    "commit_index": entry["index"],
                    "term": entry["term"],
                    "timestamp": entry["timestamp"],
                }
                self.idempotency_cache[entry["idempotency_key"]] = resp_obj
                idem_records.append(
                    (entry["idempotency_key"], entry["index"], resp_obj, entry["timestamp"])
                )

            self.last_applied = next_idx

        self.storage.save_kv_and_applied(
            kv_state=self.kv_state,
            commit_index=self.commit_index,
            last_applied=self.last_applied,
            idempotency_records=idem_records or None,
        )

    def _maybe_compact_snapshot_sync(self) -> Optional[Dict[str, Any]]:
        if len(self.log) < self.settings.snapshot_threshold:
            return None
        if self.last_applied <= self.snapshot_index:
            return None
        return self._create_snapshot_sync()

    def _create_snapshot_sync(self) -> Optional[Dict[str, Any]]:
        if self.last_applied <= self.snapshot_index:
            return None
        snap_idx = self.last_applied
        snap_term = self.term_at(snap_idx) or self.current_term
        snap = self.storage.save_snapshot_and_compact(
            last_included_index=snap_idx,
            last_included_term=snap_term,
            kv_state=self.kv_state,
            idempotency_cache=self.idempotency_cache,
            current_term=self.current_term,
            voted_for=self.voted_for,
            commit_index=self.commit_index,
            last_applied=self.last_applied,
        )
        self.snapshot_index = snap_idx
        self.snapshot_term = snap_term
        self.log = [e for e in self.log if e["index"] > snap_idx]
        self.storage.append_event(
            timestamp=_utc_now(),
            category="snapshot_created",
            description=f"{self.node_id} compacted log into snapshot at index {snap_idx} (Term {snap_term}).",
            term=self.current_term,
            log_index=snap_idx,
        )
        return snap

    # ------------------------------------------------------------------
    # Async Lifecycle & Background Raft Loops
    # ------------------------------------------------------------------
    async def start(self) -> None:
        self._stop_event.clear()
        rpc_sec = self.settings.rpc_timeout_ms / 1000.0
        timeout = httpx.Timeout(connect=min(0.35, rpc_sec), read=rpc_sec, write=rpc_sec, pool=rpc_sec)
        if self.transport is not None:
            self._http_client = httpx.AsyncClient(transport=self.transport, timeout=timeout)
        else:
            self._http_client = httpx.AsyncClient(
                timeout=timeout,
                verify=self.settings.tls_verify,
            )
        self._tasks = [
            asyncio.create_task(self._election_loop(), name=f"{self.node_id}-election"),
            asyncio.create_task(self._heartbeat_loop(), name=f"{self.node_id}-heartbeat"),
        ]

    async def stop(self) -> None:
        self._stop_event.set()
        for t in self._tasks:
            t.cancel()
        for t in self._tasks:
            try:
                await t
            except asyncio.CancelledError:
                pass
        self._tasks.clear()
        if self._http_client:
            await self._http_client.aclose()
            self._http_client = None

    async def _election_loop(self) -> None:
        while not self._stop_event.is_set():
            try:
                await asyncio.sleep(0.08)
                async with self._lock:
                    if self.role == "leader":
                        continue
                    if time.monotonic() < self._election_deadline:
                        continue
                await self.start_election(reason="Randomized election timeout elapsed")
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                self.logger.warning(
                    "Election loop error",
                    extra={"extra_fields": {"node_id": self.node_id, "error": str(exc)}},
                )

    async def _heartbeat_loop(self) -> None:
        interval = self.settings.raft_heartbeat_interval_ms / 1000.0
        while not self._stop_event.is_set():
            try:
                await asyncio.sleep(interval)
                async with self._lock:
                    if self.role != "leader":
                        continue
                await self._replicate_to_all_peers()
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                self.logger.warning(
                    "Heartbeat loop error",
                    extra={"extra_fields": {"node_id": self.node_id, "error": str(exc)}},
                )

    # ------------------------------------------------------------------
    # Authenticated HTTP RPC Transport (with Real Fault Injection)
    # ------------------------------------------------------------------
    def _record_rpc_metric(self, latency_ms: float, ok: bool) -> None:
        self.total_rpcs += 1
        if not ok:
            self.failed_rpcs += 1
        self.rpc_latencies_ms.append(round(latency_ms, 2))
        if len(self.rpc_latencies_ms) > 100:
            self.rpc_latencies_ms = self.rpc_latencies_ms[-100:]

    async def _send_rpc(self, peer_id: str, path: str, body: Dict[str, Any]) -> Optional[Dict[str, Any]]:
        if peer_id in self.blocked_peers:
            self.peer_reachability[peer_id] = False
            self._record_rpc_metric(0.0, False)
            return None

        if self.packet_loss_pct > 0 and random.random() * 100.0 < self.packet_loss_pct:
            self.peer_reachability[peer_id] = False
            self._record_rpc_metric(0.0, False)
            return None

        if self.network_delay_ms > 0:
            await asyncio.sleep(self.network_delay_ms / 1000.0)

        base_url = self.peers.get(peer_id)
        if not base_url or not self._http_client:
            return None

        raw_bytes = json.dumps(body, separators=(",", ":")).encode("utf-8")
        headers = sign_internal_request(
            secret=self.settings.cluster_internal_secret,
            sender_node_id=self.node_id,
            method="POST",
            path=path,
            body_bytes=raw_bytes,
        )
        headers["Content-Type"] = "application/json"

        start_t = time.perf_counter()
        try:
            resp = await self._http_client.post(f"{base_url}{path}", content=raw_bytes, headers=headers)
            elapsed_ms = (time.perf_counter() - start_t) * 1000.0
            if resp.status_code == 200:
                self.peer_reachability[peer_id] = True
                self._record_rpc_metric(elapsed_ms, True)
                return resp.json()
            self.peer_reachability[peer_id] = False
            self._record_rpc_metric(elapsed_ms, False)
            return None
        except Exception:
            elapsed_ms = (time.perf_counter() - start_t) * 1000.0
            self.peer_reachability[peer_id] = False
            self._record_rpc_metric(elapsed_ms, False)
            return None

    def check_incoming_peer_allowed(self, sender_id: str) -> None:
        if sender_id in self.blocked_peers:
            raise RaftError(503, f"Simulated network partition: {self.node_id} blocked packets from {sender_id}.")

    # ------------------------------------------------------------------
    # Raft Elections (RequestVote RPC)
    # ------------------------------------------------------------------
    async def start_election(self, reason: str = "Election triggered") -> Dict[str, Any]:
        async with self._lock:
            self.current_term += 1
            self.role = "candidate"
            self.voted_for = self.node_id
            self.leader_id = None
            self.election_count += 1
            self._reset_election_timer()
            election_term = self.current_term
            last_idx = self.last_log_index()
            last_term = self.last_log_term()

            self.storage.save_meta(
                current_term=self.current_term,
                voted_for=self.voted_for,
                commit_index=self.commit_index,
                last_applied=self.last_applied,
                snapshot_index=self.snapshot_index,
                snapshot_term=self.snapshot_term,
            )
            self.storage.append_event(
                timestamp=_utc_now(),
                category="election_started",
                description=f"{self.node_id} started election for Term {election_term} ({reason}).",
                term=election_term,
                log_index=last_idx,
            )

        # Send RequestVote RPCs in parallel outside lock
        req_payload = {
            "term": election_term,
            "candidate_id": self.node_id,
            "last_log_index": last_idx,
            "last_log_term": last_term,
        }
        peer_ids = list(self.peers.keys())
        responses = await asyncio.gather(
            *(self._send_rpc(pid, "/internal/raft/request-vote", req_payload) for pid in peer_ids)
        )

        votes = 1  # Self-vote
        voters = [self.node_id]
        won = False

        async with self._lock:
            # Verify we are still candidate in the exact election_term
            if self.role != "candidate" or self.current_term != election_term:
                return {
                    "won": False,
                    "term": self.current_term,
                    "role": self.role,
                    "voters": voters,
                }

            for pid, resp in zip(peer_ids, responses):
                if not resp:
                    continue
                resp_term = int(resp["term"])
                if resp_term > self.current_term:
                    self._become_follower_locked(resp_term, leader_id=None)
                    return {
                        "won": False,
                        "term": self.current_term,
                        "role": self.role,
                        "voters": voters,
                    }
                if resp.get("vote_granted") and resp_term == election_term:
                    votes += 1
                    voters.append(pid)

            if votes >= self.quorum_size:
                self.role = "leader"
                self.leader_id = self.node_id
                self.last_heartbeat_at = _utc_now()
                next_idx = self.last_log_index() + 1
                self.next_index = {pid: next_idx for pid in self.peers}
                self.match_index = {pid: 0 for pid in self.peers}
                won = True
                self.storage.append_event(
                    timestamp=_utc_now(),
                    category="leader_elected",
                    description=(
                        f"{self.node_id} elected Raft leader for Term {self.current_term} "
                        f"with {votes}/{len(self.all_node_ids)} votes ({', '.join(voters)})."
                    ),
                    term=self.current_term,
                    log_index=self.commit_index,
                )

        if won:
            await self._replicate_to_all_peers()

        return {
            "won": won,
            "term": self.current_term,
            "role": self.role,
            "voters": voters,
        }

    def _become_follower_locked(self, new_term: int, leader_id: Optional[str]) -> None:
        term_changed = new_term > self.current_term
        self.role = "follower"
        if term_changed:
            self.current_term = new_term
            self.voted_for = None
        if leader_id is not None:
            self.leader_id = leader_id
        self.storage.save_meta(
            current_term=self.current_term,
            voted_for=self.voted_for,
            commit_index=self.commit_index,
            last_applied=self.last_applied,
            snapshot_index=self.snapshot_index,
            snapshot_term=self.snapshot_term,
            write_wal=term_changed,
        )

    async def handle_request_vote(
        self,
        term: int,
        candidate_id: str,
        last_log_index: int,
        last_log_term: int,
    ) -> Dict[str, Any]:
        self.check_incoming_peer_allowed(candidate_id)
        async with self._lock:
            if term < self.current_term:
                return {"term": self.current_term, "vote_granted": False}

            if term > self.current_term:
                self._become_follower_locked(term, leader_id=None)

            # Raft §5.4.1 Log Up-To-Date Safety Check
            own_last_term = self.last_log_term()
            own_last_idx = self.last_log_index()
            log_ok = (last_log_term > own_last_term) or (
                last_log_term == own_last_term and last_log_index >= own_last_idx
            )

            can_vote = self.voted_for is None or self.voted_for == candidate_id
            if can_vote and log_ok:
                self.voted_for = candidate_id
                self._reset_election_timer()
                self.storage.save_meta(
                    current_term=self.current_term,
                    voted_for=self.voted_for,
                    commit_index=self.commit_index,
                    last_applied=self.last_applied,
                    snapshot_index=self.snapshot_index,
                    snapshot_term=self.snapshot_term,
                )
                self.storage.append_event(
                    timestamp=_utc_now(),
                    category="vote_granted",
                    description=f"{self.node_id} granted vote to {candidate_id} for Term {self.current_term}.",
                    term=self.current_term,
                )
                return {"term": self.current_term, "vote_granted": True}

            return {"term": self.current_term, "vote_granted": False}

    # ------------------------------------------------------------------
    # Raft Log Replication & Snapshots (AppendEntries / InstallSnapshot)
    # ------------------------------------------------------------------
    async def handle_append_entries(
        self,
        term: int,
        leader_id: str,
        prev_log_index: int,
        prev_log_term: int,
        entries: List[Dict[str, Any]],
        leader_commit: int,
    ) -> Dict[str, Any]:
        self.check_incoming_peer_allowed(leader_id)
        async with self._lock:
            if term < self.current_term:
                return {
                    "term": self.current_term,
                    "success": False,
                    "match_index": self.last_log_index(),
                    "conflict_index": None,
                }

            if term > self.current_term or self.role != "follower" or self.leader_id != leader_id:
                self._become_follower_locked(term, leader_id=leader_id)
            self._reset_election_timer()
            self.last_heartbeat_at = _utc_now()
            self.peer_reachability[leader_id] = True

            # Raft §5.3 Log Matching Property
            if prev_log_index > 0:
                if prev_log_index < self.snapshot_index:
                    return {
                        "term": self.current_term,
                        "success": False,
                        "match_index": self.snapshot_index,
                        "conflict_index": self.snapshot_index + 1,
                    }
                local_prev_term = self.term_at(prev_log_index)
                if local_prev_term is None or local_prev_term != prev_log_term:
                    conflict_idx = min(prev_log_index, self.last_log_index() + 1)
                    return {
                        "term": self.current_term,
                        "success": False,
                        "match_index": self.last_log_index(),
                        "conflict_index": max(self.snapshot_index + 1, conflict_idx),
                    }

            # Reconcile conflicting suffix & append new entries
            if entries:
                truncate_from: Optional[int] = None
                to_append: List[Dict[str, Any]] = []
                for incoming in entries:
                    idx = int(incoming["index"])
                    existing = self.entry_at(idx)
                    if existing is not None:
                        if int(existing["term"]) != int(incoming["term"]):
                            truncate_from = idx
                            break
                    else:
                        to_append.append(incoming)

                if truncate_from is not None:
                    # Only ever truncate uncommitted entries (safety invariant!)
                    if truncate_from <= self.commit_index:
                        return {
                            "term": self.current_term,
                            "success": False,
                            "match_index": self.commit_index,
                            "conflict_index": self.commit_index + 1,
                        }
                    kept = [e for e in self.log if e["index"] < truncate_from]
                    remaining_incoming = [e for e in entries if int(e["index"]) >= truncate_from]
                    self.log = kept + remaining_incoming
                    self.storage.replace_log_from_index(truncate_from, remaining_incoming)
                    self.storage.append_event(
                        timestamp=_utc_now(),
                        category="log_reconciled",
                        description=f"{self.node_id} truncated conflicting uncommitted suffix from index {truncate_from}.",
                        term=self.current_term,
                        log_index=truncate_from,
                    )
                elif to_append:
                    for item in to_append:
                        self.log.append(item)
                        self.storage.append_log_entry(item)

            # Advance commitIndex if leaderCommit > commitIndex
            if leader_commit > self.commit_index:
                self.commit_index = min(leader_commit, self.last_log_index())
                self._apply_committed_entries_sync()
                self._maybe_compact_snapshot_sync()

            return {
                "term": self.current_term,
                "success": True,
                "match_index": self.last_log_index(),
                "conflict_index": None,
            }

    async def handle_install_snapshot(
        self,
        term: int,
        leader_id: str,
        last_included_index: int,
        last_included_term: int,
        snapshot_doc: Dict[str, Any],
    ) -> Dict[str, Any]:
        self.check_incoming_peer_allowed(leader_id)
        async with self._lock:
            if term < self.current_term:
                return {"term": self.current_term, "success": False}

            self._become_follower_locked(term, leader_id=leader_id)
            self._reset_election_timer()
            self.last_heartbeat_at = _utc_now()

            if last_included_index <= self.snapshot_index or last_included_index <= self.commit_index:
                return {"term": self.current_term, "success": True}

            payload = self.storage.restore_from_snapshot(
                snapshot_doc, current_term=self.current_term, voted_for=self.voted_for
            )
            self.snapshot_index = int(payload["last_included_index"])
            self.snapshot_term = int(payload["last_included_term"])
            self.commit_index = max(self.commit_index, self.snapshot_index)
            self.last_applied = max(self.last_applied, self.snapshot_index)
            self.kv_state = payload["kv_state"]
            self.idempotency_cache = payload.get("idempotency_cache", {})
            self.log = [e for e in self.log if e["index"] > self.snapshot_index]

            self.storage.append_event(
                timestamp=_utc_now(),
                category="snapshot_installed",
                description=(
                    f"{self.node_id} installed snapshot from {leader_id} "
                    f"(last_included_index={self.snapshot_index}, term={self.snapshot_term})."
                ),
                term=self.current_term,
                log_index=self.snapshot_index,
            )
            return {"term": self.current_term, "success": True}

    async def _replicate_to_peer(self, peer_id: str) -> Tuple[str, bool]:
        for _attempt in range(5):
            async with self._lock:
                if self.role != "leader":
                    return peer_id, False
                term = self.current_term
                next_idx = self.next_index.get(peer_id, self.last_log_index() + 1)

                # If follower fell behind our compacted snapshot, send InstallSnapshot RPC
                if next_idx <= self.snapshot_index:
                    snap = self.storage.load_snapshot()
                    if snap is not None:
                        snap_payload = {
                            "term": term,
                            "leader_id": self.node_id,
                            "last_included_index": self.snapshot_index,
                            "last_included_term": self.snapshot_term,
                            "snapshot_doc": snap,
                        }
                        use_snapshot = True
                    else:
                        use_snapshot = False
                else:
                    use_snapshot = False

                if not use_snapshot:
                    prev_idx = next_idx - 1
                    prev_term = self.term_at(prev_idx)
                    if prev_term is None:
                        prev_idx = self.snapshot_index
                        prev_term = self.snapshot_term
                        entries = list(self.log)
                    else:
                        entries = [e for e in self.log if e["index"] >= next_idx]
                    ae_payload = {
                        "term": term,
                        "leader_id": self.node_id,
                        "prev_log_index": prev_idx,
                        "prev_log_term": prev_term,
                        "entries": entries,
                        "leader_commit": self.commit_index,
                    }

            if use_snapshot:
                resp = await self._send_rpc(peer_id, "/internal/raft/install-snapshot", snap_payload)
                if not resp:
                    return peer_id, False
                async with self._lock:
                    if int(resp["term"]) > self.current_term:
                        self._become_follower_locked(int(resp["term"]), leader_id=None)
                        return peer_id, False
                    if resp.get("success") and self.role == "leader" and self.current_term == term:
                        self.next_index[peer_id] = self.snapshot_index + 1
                        self.match_index[peer_id] = max(
                            self.match_index.get(peer_id, 0), self.snapshot_index
                        )
                        # Continue loop to replicate any post-snapshot entries immediately
                        if self.last_log_index() > self.snapshot_index:
                            continue
                        return peer_id, True
                return peer_id, False

            resp = await self._send_rpc(peer_id, "/internal/raft/append-entries", ae_payload)
            if not resp:
                return peer_id, False

            async with self._lock:
                resp_term = int(resp["term"])
                if resp_term > self.current_term:
                    self._become_follower_locked(resp_term, leader_id=None)
                    return peer_id, False

                if self.role != "leader" or self.current_term != term:
                    return peer_id, False

                if resp.get("success"):
                    matched = int(resp["match_index"])
                    self.match_index[peer_id] = max(self.match_index.get(peer_id, 0), matched)
                    self.next_index[peer_id] = self.match_index[peer_id] + 1
                    self._advance_commit_index_locked()
                    return peer_id, True

                # Decrement nextIndex on log mismatch and retry immediately within this round
                conflict = resp.get("conflict_index")
                if conflict is not None:
                    self.next_index[peer_id] = max(
                        1, min(self.next_index.get(peer_id, 1) - 1, int(conflict))
                    )
                else:
                    self.next_index[peer_id] = max(1, self.next_index.get(peer_id, 1) - 1)
        return peer_id, False

    def _advance_commit_index_locked(self) -> None:
        """Raft §5.3/§5.4.2: Commit the highest N > commitIndex stored on a majority with log[N].term == currentTerm."""
        if self.role != "leader":
            return
        max_idx = self.last_log_index()
        new_commit = self.commit_index
        for n in range(max_idx, self.commit_index, -1):
            t = self.term_at(n)
            if t != self.current_term:
                continue
            count = 1  # Leader itself
            for pid in self.peers:
                if self.match_index.get(pid, 0) >= n:
                    count += 1
            if count >= self.quorum_size:
                new_commit = n
                break

        if new_commit > self.commit_index:
            self.commit_index = new_commit
            self._apply_committed_entries_sync()
            self._maybe_compact_snapshot_sync()

    async def _replicate_to_all_peers(self) -> List[str]:
        self.last_heartbeat_at = _utc_now()
        results = await asyncio.gather(*(self._replicate_to_peer(pid) for pid in self.peers))
        return [pid for pid, ok in results if ok]

    # ------------------------------------------------------------------
    # Client Operations: Linearizable Read & Replicated Write
    # ------------------------------------------------------------------
    async def linearizable_read(
        self,
        key: Optional[str] = None,
        consistency: Literal["linearizable", "local"] = "linearizable",
    ) -> Dict[str, Any]:
        if consistency == "local":
            async with self._lock:
                if key is not None:
                    if key not in self.kv_state:
                        raise RaftError(404, f"Registry key '{key}' not found.")
                    return {"entry": copy.deepcopy(self.kv_state[key]), "commit_index": self.commit_index, "term": self.current_term}
                return {"entries": copy.deepcopy(self.kv_state), "commit_index": self.commit_index, "term": self.current_term}

        async with self._lock:
            if self.role != "leader":
                raise RaftError(
                    409,
                    f"Node {self.node_id} is a {self.role} and cannot serve linearizable reads.",
                    leader_hint=self.leader_id,
                )
            read_term = self.current_term

        # Confirm leadership via quorum heartbeat round (ReadIndex safety check)
        acked = await self._replicate_to_all_peers()
        async with self._lock:
            if self.role != "leader" or self.current_term != read_term:
                raise RaftError(409, f"Leadership lost on {self.node_id} during read confirmation.", leader_hint=self.leader_id)
            if 1 + len(acked) < self.quorum_size:
                raise RaftError(
                    503,
                    f"Quorum unavailable for linearizable read ({1 + len(acked)}/{self.quorum_size} reachable nodes).",
                )
            if key is not None:
                if key not in self.kv_state:
                    raise RaftError(404, f"Registry key '{key}' not found.")
                return {"entry": copy.deepcopy(self.kv_state[key]), "commit_index": self.commit_index, "term": self.current_term}
            return {"entries": copy.deepcopy(self.kv_state), "commit_index": self.commit_index, "term": self.current_term}

    async def propose_write(
        self,
        command_type: Literal["CREATE", "UPDATE", "DELETE"],
        key: str,
        value: Optional[str] = None,
        expected_version: Optional[int] = None,
        expected_term: Optional[int] = None,
        idempotency_key: Optional[str] = None,
        is_demo: bool = False,
    ) -> Dict[str, Any]:
        async with self._lock:
            # 1. Leadership & term validation
            if self.role != "leader":
                msg = (
                    f"Write rejected: {self.node_id} is {self.role} (Term {self.current_term}). "
                    + (f"Active leader hint: {self.leader_id}." if self.leader_id else "No known leader.")
                )
                self.storage.append_event(
                    timestamp=_utc_now(),
                    category="write_rejected",
                    description=msg,
                    term=self.current_term,
                    success=False,
                )
                raise RaftError(409, msg, leader_hint=self.leader_id)

            if expected_term is not None and expected_term != self.current_term:
                msg = (
                    f"Write rejected: stale term {expected_term} supplied for {self.node_id} "
                    f"(current Term {self.current_term})."
                )
                self.storage.append_event(
                    timestamp=_utc_now(),
                    category="write_rejected",
                    description=msg,
                    term=expected_term,
                    success=False,
                )
                raise RaftError(409, msg, leader_hint=self.node_id)

            # 2. Idempotency check
            if idempotency_key and idempotency_key in self.idempotency_cache:
                cached = self.idempotency_cache[idempotency_key]
                return {
                    "success": True,
                    "operation": cached["operation"],
                    "key": cached["key"],
                    "value": cached["value"],
                    "version": cached["version"],
                    "commit_index": cached["commit_index"],
                    "log_index": cached["commit_index"],
                    "term": cached["term"],
                    "leader_id": self.node_id,
                    "acks": [self.node_id] + [p for p, ok in self.peer_reachability.items() if ok],
                    "quorum_required": self.quorum_size,
                    "idempotent_replay": True,
                    "message": f"Idempotent replay for '{key}' (committed at index {cached['commit_index']}).",
                }

            # 3. Validate command against current state machine
            existing = self.kv_state.get(key)
            if command_type == "CREATE":
                if existing is not None:
                    raise RaftError(409, f"Write rejected: key '{key}' already exists at version {existing['version']}.")
                new_version = 1
            elif command_type == "UPDATE":
                if existing is None:
                    raise RaftError(404, f"Write rejected: key '{key}' does not exist.")
                if expected_version is not None and existing["version"] != expected_version:
                    raise RaftError(
                        409,
                        f"Write rejected: version conflict for '{key}' (expected v{expected_version}, current v{existing['version']}).",
                    )
                new_version = int(existing["version"]) + 1
            elif command_type == "DELETE":
                if existing is None:
                    raise RaftError(404, f"Write rejected: key '{key}' does not exist.")
                new_version = int(existing["version"])
            else:
                raise RaftError(400, f"Unsupported command: {command_type}")

            # 4. Append entry to leader's persistent WAL & log
            now = _utc_now()
            log_idx = self.last_log_index() + 1
            propose_term = self.current_term
            entry: Dict[str, Any] = {
                "index": log_idx,
                "term": propose_term,
                "command_type": command_type,
                "key": key,
                "value": value,
                "version": new_version,
                "idempotency_key": idempotency_key,
                "is_demo": is_demo,
                "timestamp": now,
            }
            self.log.append(entry)
            self.storage.append_log_entry(entry)
            self.storage.append_event(
                timestamp=now,
                category="write_proposed",
                description=f"{command_type} '{key}' appended at log index {log_idx} (Term {propose_term}).",
                term=propose_term,
                log_index=log_idx,
            )

        # 5. Replicate via real AppendEntries RPCs to peers (try up to 2 rounds if nextIndex needed backoff)
        acked_peers: List[str] = []
        for _ in range(2):
            acked_peers = await self._replicate_to_all_peers()
            async with self._lock:
                if self.role != "leader" or self.current_term != propose_term:
                    msg = f"Write rejected: {self.node_id} lost leadership during replication."
                    self.storage.append_event(
                        timestamp=_utc_now(),
                        category="write_rejected",
                        description=msg,
                        term=propose_term,
                        log_index=log_idx,
                        success=False,
                    )
                    raise RaftError(409, msg, leader_hint=self.leader_id)
                if self.commit_index >= log_idx:
                    break

        async with self._lock:
            acks = [self.node_id] + [
                pid for pid in self.peers if self.match_index.get(pid, 0) >= log_idx
            ]
            if self.commit_index < log_idx:
                msg = (
                    f"Write rejected (quorum unavailable): {self.node_id} received {len(acks)}/{self.quorum_size} "
                    f"Raft replications for index #{log_idx}. Entry remains uncommitted and NOT applied."
                )
                self.storage.append_event(
                    timestamp=_utc_now(),
                    category="write_rejected",
                    description=msg,
                    term=propose_term,
                    log_index=log_idx,
                    success=False,
                )
                raise RaftError(503, msg)

            self.storage.append_event(
                timestamp=_utc_now(),
                category="write_committed",
                description=(
                    f"{command_type} '{key}' committed at index {log_idx} (v{new_version}, Term {propose_term}) "
                    f"with ACKs from {', '.join(acks)}."
                ),
                term=propose_term,
                log_index=log_idx,
            )
            return {
                "success": True,
                "operation": command_type,
                "key": key,
                "value": value if command_type != "DELETE" else None,
                "version": new_version,
                "commit_index": log_idx,
                "log_index": log_idx,
                "term": propose_term,
                "leader_id": self.node_id,
                "acks": acks,
                "quorum_required": self.quorum_size,
                "idempotent_replay": False,
                "message": f"{command_type} '{key}' committed at index {log_idx} with {len(acks)}/{len(self.all_node_ids)} ACKs.",
            }

    # ------------------------------------------------------------------
    # Network Fault Injection & Diagnostics
    # ------------------------------------------------------------------
    async def configure_faults(
        self,
        blocked_peers: Optional[List[str]] = None,
        delay_ms: Optional[int] = None,
        packet_loss_pct: Optional[float] = None,
        clear_all: bool = False,
    ) -> Dict[str, Any]:
        async with self._lock:
            if clear_all:
                self.blocked_peers.clear()
                self.network_delay_ms = 0
                self.packet_loss_pct = 0.0
                for pid in self.peers:
                    self.peer_reachability[pid] = True
                self.storage.append_event(
                    timestamp=_utc_now(),
                    category="network_healed",
                    description=f"{self.node_id} cleared all network fault rules.",
                    term=self.current_term,
                )
            else:
                if blocked_peers is not None:
                    self.blocked_peers = {p for p in blocked_peers if p in self.peers}
                    for pid in self.peers:
                        if pid in self.blocked_peers:
                            self.peer_reachability[pid] = False
                if delay_ms is not None:
                    self.network_delay_ms = max(0, min(5000, delay_ms))
                if packet_loss_pct is not None:
                    self.packet_loss_pct = max(0.0, min(100.0, packet_loss_pct))
                self.storage.append_event(
                    timestamp=_utc_now(),
                    category="network_fault_configured",
                    description=(
                        f"{self.node_id} network faults updated: blocked={sorted(self.blocked_peers)}, "
                        f"delay={self.network_delay_ms}ms, loss={self.packet_loss_pct}%."
                    ),
                    term=self.current_term,
                )
            return {
                "node_id": self.node_id,
                "blocked_peers": sorted(self.blocked_peers),
                "delay_ms": self.network_delay_ms,
                "packet_loss_pct": self.packet_loss_pct,
            }

    async def trigger_snapshot(self) -> Optional[Dict[str, Any]]:
        async with self._lock:
            return self._create_snapshot_sync()

    async def get_status(self) -> Dict[str, Any]:
        async with self._lock:
            avg_lat = (
                round(sum(self.rpc_latencies_ms) / len(self.rpc_latencies_ms), 2)
                if self.rpc_latencies_ms
                else 0.0
            )
            reachable = [self.node_id] + [
                pid for pid, up in self.peer_reachability.items() if up and pid not in self.blocked_peers
            ]
            return {
                "node_id": self.node_id,
                "status": "online",
                "role": self.role,
                "term": self.current_term,
                "voted_for": self.voted_for,
                "leader_id": self.leader_id,
                "commit_index": self.commit_index,
                "last_applied": self.last_applied,
                "last_log_index": self.last_log_index(),
                "last_log_term": self.last_log_term(),
                "snapshot_index": self.snapshot_index,
                "snapshot_term": self.snapshot_term,
                "has_quorum": len(reachable) >= self.quorum_size,
                "reachable_nodes": reachable,
                "connectivity": {
                    pid: (self.peer_reachability.get(pid, False) and pid not in self.blocked_peers)
                    for pid in self.peers
                },
                "blocked_peers": sorted(self.blocked_peers),
                "network_delay_ms": self.network_delay_ms,
                "packet_loss_pct": self.packet_loss_pct,
                "next_index": dict(self.next_index) if self.role == "leader" else {},
                "match_index": dict(self.match_index) if self.role == "leader" else {},
                "last_heartbeat": self.last_heartbeat_at,
                "election_count": self.election_count,
                "total_rpcs": self.total_rpcs,
                "failed_rpcs": self.failed_rpcs,
                "avg_rpc_latency_ms": avg_lat,
                "log_entries": list(self.log[-100:]),
                "uncommitted_count": max(0, self.last_log_index() - self.commit_index),
                "kv_state": copy.deepcopy(self.kv_state),
                "events": self.storage.get_events(limit=60),
            }
