"""Core distributed cluster simulation engine with leader election, quorum replication,
network partition enforcement, and state recovery synchronization.

Consistency Model (Simplified Raft-Inspired Protocol for 3 Nodes):
- Cluster size: 3 fixed nodes (node-a, node-b, node-c). Majority quorum = 2.
- All writes must enter through an online node that holds leadership in the current term
  and can obtain direct acknowledgements from at least 2 online connected nodes (itself + >=1 peer).
- Stale leaders (lower term than active quorum leader, or isolated without quorum) are rejected.
- Uncommitted entries (e.g. writes attempted without quorum) are never applied to the committed
  KV registry and are rolled back when the node reconciles with an authoritative quorum leader.
- Recovered or rejoined nodes always rejoin as followers, never automatically reclaim leadership,
  and synchronize missing committed log entries in index order before participating normally.
"""

from __future__ import annotations

import copy
import threading
from datetime import datetime, timezone
from typing import Any, Callable, Dict, List, Optional, Tuple

from .models import (
    ClusterEventResponse,
    ClusterOverview,
    ElectionResult,
    EventListResponse,
    LocalRegistryItem,
    LogEntryResponse,
    NetworkLink,
    NodeActionResult,
    NodeReplicationStatus,
    NodeState,
    PartitionResult,
    RegistryEntryResponse,
    RegistryListResponse,
    ReplicationStatusResponse,
    WriteOperationResult,
)
from .storage import ClusterStorage

NODE_IDS: List[str] = ["node-a", "node-b", "node-c"]
NODE_LABELS: Dict[str, str] = {
    "node-a": "Node A",
    "node-b": "Node B",
    "node-c": "Node C",
}
LINK_PAIRS: List[Tuple[str, str]] = [
    ("node-a", "node-b"),
    ("node-a", "node-c"),
    ("node-b", "node-c"),
]
QUORUM_SIZE = 2

DEMO_ENTRIES: List[Tuple[str, str]] = [
    ("service.auth.url", "https://auth.internal.cloud:8443/v2"),
    ("feature.dark_mode", "true"),
    ("database.primary", "postgres://db-prod-01.internal:5432/registry"),
    ("api.rate_limit", "1500/min"),
    ("service.payment.endpoint", "https://payments.core.internal/api/v1"),
]


class ClusterOperationError(Exception):
    """Domain error with explicit HTTP status code for API translation."""

    def __init__(self, status_code: int, message: str, detail: Optional[Dict[str, Any]] = None) -> None:
        super().__init__(message)
        self.status_code = status_code
        self.message = message
        self.detail = detail or {}


def _utc_now() -> str:
    return datetime.now(timezone.utc).isoformat()


def _link_key(u: str, v: str) -> Tuple[str, str]:
    return (u, v) if u < v else (v, u)


class ClusterManager:
    """Thread-safe coordinator for the 3-node replicated KV registry."""

    def __init__(
        self,
        storage: ClusterStorage,
        seed_demo_data: bool = True,
        on_state_change: Optional[Callable[[], None]] = None,
    ) -> None:
        self.storage = storage
        self.seed_demo_data = seed_demo_data
        self.on_state_change = on_state_change
        self._lock = threading.RLock()

        # In-memory authoritative simulator state (persisted to SQLite on every mutation)
        self.current_term: int = 1
        self.committed_index: int = 0
        self.latest_log_index: int = 0
        self.nodes: Dict[str, Dict[str, Any]] = {}
        self.links: Dict[Tuple[str, str], bool] = {}
        self.log_entries: List[Dict[str, Any]] = []
        self.node_logs: Dict[str, List[Dict[str, Any]]] = {}
        self.node_registries: Dict[str, Dict[str, Dict[str, Any]]] = {}
        self._active_traffic_links: set[Tuple[str, str]] = set()

        self._load_or_initialize()

    def _notify(self) -> None:
        if self.on_state_change:
            try:
                self.on_state_change()
            except Exception:
                pass

    def _record_event(
        self,
        category: str,
        description: str,
        node_id: Optional[str] = None,
        operation: Optional[str] = None,
        log_index: Optional[int] = None,
        term: Optional[int] = None,
        success: bool = True,
    ) -> Dict[str, Any]:
        return self.storage.append_event(
            timestamp=_utc_now(),
            category=category,
            node_id=node_id,
            description=description,
            operation=operation,
            log_index=log_index,
            term=term if term is not None else self.current_term,
            success=success,
        )

    def _persist(self) -> None:
        meta = {
            "current_term": self.current_term,
            "committed_index": self.committed_index,
            "latest_log_index": self.latest_log_index,
        }
        nodes_list = [self.nodes[nid] for nid in NODE_IDS]
        links_list = [(u, v, self.links[(u, v)]) for (u, v) in LINK_PAIRS]
        self.storage.save_full_state(
            meta=meta,
            nodes=nodes_list,
            links=links_list,
            log_entries=self.log_entries,
            node_logs=self.node_logs,
            node_registries=self.node_registries,
        )

    def _load_or_initialize(self) -> None:
        with self._lock:
            if self.storage.has_cluster_state():
                data = self.storage.load_full_state()
                meta = data["meta"]
                self.current_term = int(meta.get("current_term", 1))
                self.committed_index = int(meta.get("committed_index", 0))
                self.latest_log_index = int(meta.get("latest_log_index", 0))
                self.nodes = {n["node_id"]: n for n in data["nodes"]}
                self.links = {_link_key(u, v): conn for (u, v, conn) in data["links"]}
                for pair in LINK_PAIRS:
                    self.links.setdefault(pair, True)
                self.log_entries = data["log_entries"]
                self.node_logs = {nid: data["node_logs"].get(nid, []) for nid in NODE_IDS}
                self.node_registries = {
                    nid: data["node_registries"].get(nid, {}) for nid in NODE_IDS
                }
                return

            now = _utc_now()
            self.current_term = 1
            self.committed_index = 0
            self.latest_log_index = 0
            self.links = {pair: True for pair in LINK_PAIRS}
            self.log_entries = []
            self.node_logs = {nid: [] for nid in NODE_IDS}
            self.node_registries = {nid: {} for nid in NODE_IDS}

            self.nodes = {
                nid: {
                    "node_id": nid,
                    "label": NODE_LABELS[nid],
                    "status": "online",
                    "role": "leader" if nid == "node-a" else "follower",
                    "term": 1,
                    "last_heartbeat": now,
                    "replication_index": 0,
                    "commit_index": 0,
                }
                for nid in NODE_IDS
            }

            self._persist()
            self._record_event(
                category="cluster_initialized",
                description="Initialized 3-node cluster (Node A, Node B, Node C) with majority quorum = 2.",
                term=1,
            )
            self._record_event(
                category="leader_elected",
                node_id="node-a",
                description="Node A elected initial cluster leader for Term 1.",
                term=1,
            )

            if self.seed_demo_data:
                for key, value in DEMO_ENTRIES:
                    self._internal_write(
                        operation="CREATE",
                        key=key,
                        value=value,
                        is_demo=True,
                        record_request_event=False,
                    )

    # ------------------------------------------------------------------
    # Connectivity & Quorum Helpers
    # ------------------------------------------------------------------
    def _is_link_up(self, u: str, v: str) -> bool:
        if u == v:
            return True
        return self.links.get(_link_key(u, v), False)

    def _can_communicate(self, u: str, v: str) -> bool:
        if self.nodes[u]["status"] != "online" or self.nodes[v]["status"] != "online":
            return False
        if u == v:
            return True
        return self._is_link_up(u, v)

    def _reachable_online_nodes(self, origin: str) -> List[str]:
        if self.nodes[origin]["status"] != "online":
            return []
        return [nid for nid in NODE_IDS if self._can_communicate(origin, nid)]

    def _has_quorum(self, node_id: str) -> bool:
        return len(self._reachable_online_nodes(node_id)) >= QUORUM_SIZE

    def _get_active_quorum_leader(self) -> Optional[str]:
        """Return the online leader that holds quorum and is not stale in term or commit index."""
        candidates: List[str] = []
        for nid in NODE_IDS:
            node = self.nodes[nid]
            if node["status"] != "online" or node["role"] != "leader":
                continue
            reachable = self._reachable_online_nodes(nid)
            if len(reachable) < QUORUM_SIZE:
                continue
            # A leader with an older term or behind a reachable peer's commit index is stale
            if node["term"] < self.current_term:
                continue
            max_reachable_commit = max(self.nodes[p]["commit_index"] for p in reachable)
            if node["commit_index"] < max_reachable_commit:
                continue
            candidates.append(nid)
        if not candidates:
            return None
        candidates.sort(key=lambda nid: (-self.nodes[nid]["term"], NODE_IDS.index(nid)))
        return candidates[0]

    def _get_any_online_leader(self) -> Optional[str]:
        active = self._get_active_quorum_leader()
        if active:
            return active
        leaders = [
            nid
            for nid in NODE_IDS
            if self.nodes[nid]["status"] == "online" and self.nodes[nid]["role"] == "leader"
        ]
        if not leaders:
            return None
        leaders.sort(key=lambda nid: (-self.nodes[nid]["term"], NODE_IDS.index(nid)))
        return leaders[0]

    def _partition_active(self) -> bool:
        return any(not connected for connected in self.links.values())

    def _authoritative_registry_snapshot(self) -> Dict[str, Dict[str, Any]]:
        """Derive authoritative committed KV state from committed log entries."""
        active_leader = self._get_active_quorum_leader()
        if active_leader:
            return copy.deepcopy(self.node_registries[active_leader])

        # Fallback when quorum is absent: node with the highest persisted commit_index
        best_node = max(NODE_IDS, key=lambda nid: (self.nodes[nid]["commit_index"], -NODE_IDS.index(nid)))
        return copy.deepcopy(self.node_registries[best_node])

    def _rebuild_registry_from_committed_log(self, up_to_index: Optional[int] = None) -> Dict[str, Dict[str, Any]]:
        registry: Dict[str, Dict[str, Any]] = {}
        for entry in self.log_entries:
            if entry["status"] != "committed":
                continue
            if up_to_index is not None and entry["index"] > up_to_index:
                continue
            key = entry["key"]
            if entry["operation"] == "DELETE":
                registry.pop(key, None)
            else:
                is_demo = any(k == key for k, _ in DEMO_ENTRIES) and entry["term"] == 1 and entry["index"] <= len(DEMO_ENTRIES)
                registry[key] = {
                    "key": key,
                    "value": entry["value"] or "",
                    "version": entry["version"],
                    "commit_index": entry["index"],
                    "term": entry["term"],
                    "updated_at": entry["timestamp"],
                    "updated_by_node": entry["leader_id"],
                    "is_demo": is_demo,
                }
        return registry

    # ------------------------------------------------------------------
    # Heartbeat & Reconciliation Helpers
    # ------------------------------------------------------------------
    def pulse_heartbeats(self) -> None:
        """Update heartbeat timestamps for online leaders and reachable followers."""
        with self._lock:
            now = _utc_now()
            self._active_traffic_links.clear()
            leader = self._get_active_quorum_leader()
            updated_nodes: List[Dict[str, Any]] = []
            if leader:
                self.nodes[leader]["last_heartbeat"] = now
                updated_nodes.append(self.nodes[leader])
                for peer in NODE_IDS:
                    if peer != leader and self._can_communicate(leader, peer):
                        self.nodes[peer]["last_heartbeat"] = now
                        # Connected followers adopt the active leader's term and step down if stale
                        if self.nodes[peer]["term"] < self.nodes[leader]["term"]:
                            self.nodes[peer]["term"] = self.nodes[leader]["term"]
                        if self.nodes[peer]["role"] == "leader":
                            self.nodes[peer]["role"] = "follower"
                        updated_nodes.append(self.nodes[peer])
            else:
                for nid in NODE_IDS:
                    if self.nodes[nid]["status"] == "online":
                        self.nodes[nid]["last_heartbeat"] = now
                        updated_nodes.append(self.nodes[nid])
            if updated_nodes:
                self.storage.update_heartbeats(updated_nodes)

    def _rollback_uncommitted_on_node(self, node_id: str) -> int:
        rolled = 0
        kept: List[Dict[str, Any]] = []
        for local_entry in self.node_logs[node_id]:
            if local_entry["status"] == "committed":
                kept.append(local_entry)
            else:
                rolled += 1
                for global_entry in self.log_entries:
                    if global_entry["index"] == local_entry["index"] and global_entry["status"] == "uncommitted":
                        global_entry["status"] = "rolled_back"
        self.node_logs[node_id] = kept
        self.nodes[node_id]["replication_index"] = self.nodes[node_id]["commit_index"]
        return rolled

    def _sync_follower_with_leader(self, follower_id: str, leader_id: str) -> int:
        """Synchronize a reachable online follower with the authoritative committed log."""
        if follower_id == leader_id:
            return 0
        if not self._can_communicate(leader_id, follower_id):
            return 0

        leader = self.nodes[leader_id]
        follower = self.nodes[follower_id]

        # Safety invariant: an outdated node must never overwrite a follower with newer committed state
        if leader["commit_index"] < follower["commit_index"]:
            return 0

        had_uncommitted = any(e["status"] == "uncommitted" for e in self.node_logs[follower_id])
        missing_entries = [
            e
            for e in self.log_entries
            if e["status"] == "committed" and e["index"] > follower["commit_index"]
        ]

        needs_sync = (
            bool(missing_entries)
            or had_uncommitted
            or follower["term"] < leader["term"]
            or follower["role"] == "leader"
            or follower["commit_index"] < leader["commit_index"]
        )

        if not needs_sync:
            return 0

        self._record_event(
            category="sync_started",
            node_id=follower_id,
            description=(
                f"Synchronizing {NODE_LABELS[follower_id]} from commit index {follower['commit_index']} "
                f"to authoritative index {leader['commit_index']} via {NODE_LABELS[leader_id]}."
            ),
            log_index=leader["commit_index"],
            term=leader["term"],
        )

        # Step down if follower was a stale leader
        if follower["role"] == "leader":
            follower["role"] = "follower"

        # Roll back any uncommitted entries on the follower (and mark in global log)
        rolled_back_count = self._rollback_uncommitted_on_node(follower_id)
        cleaned_local_log = list(self.node_logs[follower_id])

        existing_indices = {e["index"] for e in cleaned_local_log}
        synced_count = 0
        for entry in self.log_entries:
            if entry["status"] == "committed" and entry["index"] not in existing_indices:
                cleaned_local_log.append(
                    {
                        "index": entry["index"],
                        "term": entry["term"],
                        "operation": entry["operation"],
                        "key": entry["key"],
                        "value": entry["value"],
                        "version": entry["version"],
                        "status": "committed",
                        "timestamp": entry["timestamp"],
                    }
                )
                synced_count += 1

        cleaned_local_log.sort(key=lambda e: e["index"])
        self.node_logs[follower_id] = cleaned_local_log
        self.node_registries[follower_id] = self._rebuild_registry_from_committed_log(
            up_to_index=leader["commit_index"]
        )

        follower["term"] = leader["term"]
        follower["commit_index"] = leader["commit_index"]
        follower["replication_index"] = leader["commit_index"]
        follower["last_heartbeat"] = _utc_now()

        self._active_traffic_links.add(_link_key(leader_id, follower_id))

        rollback_note = f" (rolled back {rolled_back_count} uncommitted entry)" if rolled_back_count else ""
        self._record_event(
            category="sync_completed",
            node_id=follower_id,
            description=(
                f"{NODE_LABELS[follower_id]} synchronized {synced_count} committed entries{rollback_note} "
                f"(now at commit index {follower['commit_index']}, Term {follower['term']})."
            ),
            log_index=follower["commit_index"],
            term=follower["term"],
        )
        return synced_count

    # ------------------------------------------------------------------
    # Leader Election
    # ------------------------------------------------------------------
    def _elect_leader_internal(
        self,
        candidate_node_id: Optional[str] = None,
        reason: str = "Election triggered",
    ) -> ElectionResult:
        previous_leader = self._get_active_quorum_leader()

        if candidate_node_id is not None:
            cand = self.nodes[candidate_node_id]
            if cand["status"] != "online":
                msg = f"Election failed: {NODE_LABELS[candidate_node_id]} is offline."
                self._record_event("leader_elected", msg, node_id=candidate_node_id, success=False)
                raise ClusterOperationError(409, msg)

            reachable = self._reachable_online_nodes(candidate_node_id)
            if len(reachable) < QUORUM_SIZE:
                msg = (
                    f"Election failed: {NODE_LABELS[candidate_node_id]} only reaches {len(reachable)} "
                    f"online node(s) ({', '.join(reachable)}); quorum of {QUORUM_SIZE} required."
                )
                self._record_event("leader_elected", msg, node_id=candidate_node_id, success=False)
                raise ClusterOperationError(409, msg)

            max_peer_commit = max(self.nodes[nid]["commit_index"] for nid in reachable)
            if cand["commit_index"] < max_peer_commit:
                msg = (
                    f"Election failed: {NODE_LABELS[candidate_node_id]} commit index ({cand['commit_index']}) "
                    f"is behind reachable quorum peers ({max_peer_commit})."
                )
                self._record_event("leader_elected", msg, node_id=candidate_node_id, success=False)
                raise ClusterOperationError(409, msg)

            winner = candidate_node_id
            voters = reachable
        else:
            # Find any partition component with >= QUORUM_SIZE online nodes
            eligible_groups: List[Tuple[str, List[str]]] = []
            for nid in NODE_IDS:
                if self.nodes[nid]["status"] != "online":
                    continue
                reachable = self._reachable_online_nodes(nid)
                if len(reachable) >= QUORUM_SIZE:
                    eligible_groups.append((nid, reachable))

            if not eligible_groups:
                self.current_term += 1
                self._persist()
                msg = "No partition has majority quorum (2 online connected nodes); no leader can be elected."
                self._record_event("leader_elected", msg, term=self.current_term, success=False)
                return ElectionResult(
                    success=False,
                    elected_leader=None,
                    elected_leader_label=None,
                    term=self.current_term,
                    voters=[],
                    message=msg,
                )

            # Prefer highest commit_index, then highest term, largest reachable quorum, replication_index
            max_commit = max(self.nodes[nid]["commit_index"] for nid, _ in eligible_groups)
            top_candidates = [
                (nid, reach)
                for nid, reach in eligible_groups
                if self.nodes[nid]["commit_index"] == max_commit
            ]
            top_candidates.sort(
                key=lambda item: (
                    -self.nodes[item[0]]["term"],
                    -len(item[1]),
                    -self.nodes[item[0]]["replication_index"],
                    NODE_IDS.index(item[0]),
                )
            )
            winner, voters = top_candidates[0]

        self.current_term += 1
        new_term = self.current_term
        now = _utc_now()

        # Winner becomes leader; reachable voters recognize new term & become followers.
        # Unreachable/partitioned nodes do NOT learn about the new term yet (realistic stale state!).
        for nid in voters:
            self.nodes[nid]["term"] = new_term
            self.nodes[nid]["role"] = "leader" if nid == winner else "follower"
            self.nodes[nid]["last_heartbeat"] = now

        # Sync followers in the winning quorum
        for nid in voters:
            if nid != winner:
                self._sync_follower_with_leader(nid, winner)

        # Roll back any uncommitted entries on winner (leader must only serve committed state)
        self._rollback_uncommitted_on_node(winner)
        self.node_registries[winner] = self._rebuild_registry_from_committed_log(
            up_to_index=self.nodes[winner]["commit_index"]
        )

        self._persist()

        event_cat = "leader_changed" if previous_leader and previous_leader != winner else "leader_elected"
        msg = (
            f"{NODE_LABELS[winner]} elected leader for Term {new_term} "
            f"(voters: {', '.join(NODE_LABELS[v] for v in voters)}). {reason}."
        )
        self._record_event(
            category=event_cat,
            node_id=winner,
            description=msg,
            term=new_term,
        )

        return ElectionResult(
            success=True,
            elected_leader=winner,
            elected_leader_label=NODE_LABELS[winner],
            term=new_term,
            voters=voters,
            message=msg,
        )

    def trigger_election(self, candidate_node_id: Optional[str] = None) -> ElectionResult:
        with self._lock:
            result = self._elect_leader_internal(
                candidate_node_id=candidate_node_id,
                reason="Manual election requested",
            )
            self._notify()
            return result

    # ------------------------------------------------------------------
    # Replicated Key-Value Registry CRUD
    # ------------------------------------------------------------------
    def _internal_write(
        self,
        operation: str,
        key: str,
        value: Optional[str],
        target_node_id: Optional[str] = None,
        expected_term: Optional[int] = None,
        expected_version: Optional[int] = None,
        is_demo: bool = False,
        record_request_event: bool = True,
    ) -> WriteOperationResult:
        self._active_traffic_links.clear()

        if record_request_event:
            self._record_event(
                category="write_requested",
                node_id=target_node_id or self._get_any_online_leader(),
                description=f"{operation} requested for key '{key}'"
                + (f" via {NODE_LABELS[target_node_id]}" if target_node_id else ""),
                operation=operation,
                term=expected_term if expected_term is not None else self.current_term,
            )

        # Determine target node
        chosen_node = target_node_id
        if chosen_node is None:
            chosen_node = self._get_any_online_leader()
            if chosen_node is None:
                msg = "Write rejected: no online leader available in the cluster."
                self._record_event("write_rejected", msg, operation=operation, success=False)
                raise ClusterOperationError(503, msg)

        node = self.nodes[chosen_node]

        # 1. Node availability check
        if node["status"] != "online":
            msg = f"Write rejected: target {NODE_LABELS[chosen_node]} is offline."
            self._record_event("write_rejected", msg, node_id=chosen_node, operation=operation, success=False)
            raise ClusterOperationError(503, msg)

        # 2. Leadership role check
        if node["role"] != "leader":
            active_leader = self._get_active_quorum_leader()
            hint = f" Active leader is {NODE_LABELS[active_leader]}." if active_leader else ""
            msg = f"Write rejected: {NODE_LABELS[chosen_node]} is a follower and cannot accept writes.{hint}"
            self._record_event(
                "write_rejected", msg, node_id=chosen_node, operation=operation, term=node["term"], success=False
            )
            raise ClusterOperationError(409, msg)

        # 3. Stale term check (explicit client term OR stale leader behind active quorum term)
        if expected_term is not None and expected_term != node["term"]:
            msg = (
                f"Write rejected: stale term {expected_term} supplied for {NODE_LABELS[chosen_node]} "
                f"(current node term is {node['term']})."
            )
            self._record_event(
                "write_rejected", msg, node_id=chosen_node, operation=operation, term=expected_term, success=False
            )
            raise ClusterOperationError(409, msg)

        active_quorum_leader = self._get_active_quorum_leader()
        if active_quorum_leader and active_quorum_leader != chosen_node and node["term"] < self.nodes[active_quorum_leader]["term"]:
            msg = (
                f"Write rejected: {NODE_LABELS[chosen_node]} is a stale leader at Term {node['term']} "
                f"(active quorum leader {NODE_LABELS[active_quorum_leader]} is at Term {self.nodes[active_quorum_leader]['term']})."
            )
            self._record_event(
                "write_rejected", msg, node_id=chosen_node, operation=operation, term=node["term"], success=False
            )
            raise ClusterOperationError(409, msg)

        # 4. Validate operation against leader's committed registry
        leader_registry = self.node_registries[chosen_node]
        existing_item = leader_registry.get(key)

        if operation == "CREATE":
            if existing_item is not None:
                msg = f"Write rejected: key '{key}' already exists at version {existing_item['version']}."
                self._record_event("write_rejected", msg, node_id=chosen_node, operation=operation, success=False)
                raise ClusterOperationError(409, msg)
            new_version = 1
        elif operation == "UPDATE":
            if existing_item is None:
                msg = f"Write rejected: key '{key}' does not exist."
                self._record_event("write_rejected", msg, node_id=chosen_node, operation=operation, success=False)
                raise ClusterOperationError(404, msg)
            if expected_version is not None and existing_item["version"] != expected_version:
                msg = (
                    f"Write rejected: version conflict for '{key}' "
                    f"(expected v{expected_version}, current v{existing_item['version']})."
                )
                self._record_event("write_rejected", msg, node_id=chosen_node, operation=operation, success=False)
                raise ClusterOperationError(409, msg)
            new_version = existing_item["version"] + 1
        elif operation == "DELETE":
            if existing_item is None:
                msg = f"Write rejected: key '{key}' does not exist."
                self._record_event("write_rejected", msg, node_id=chosen_node, operation=operation, success=False)
                raise ClusterOperationError(404, msg)
            new_version = existing_item["version"]
        else:
            raise ClusterOperationError(400, f"Unsupported operation: {operation}")

        # 5. Append UNCOMMITTED entry to leader's log
        now = _utc_now()
        self.latest_log_index += 1
        log_idx = self.latest_log_index
        leader_term = node["term"]

        log_entry: Dict[str, Any] = {
            "index": log_idx,
            "term": leader_term,
            "operation": operation,
            "key": key,
            "value": value,
            "version": new_version,
            "status": "uncommitted",
            "acks": [chosen_node],
            "leader_id": chosen_node,
            "timestamp": now,
        }
        self.log_entries.append(log_entry)
        self.node_logs[chosen_node].append(
            {
                "index": log_idx,
                "term": leader_term,
                "operation": operation,
                "key": key,
                "value": value,
                "version": new_version,
                "status": "uncommitted",
                "timestamp": now,
            }
        )
        node["replication_index"] = log_idx

        # 6. Replicate AppendEntries to reachable online followers
        acks = [chosen_node]
        discovered_higher_term: Optional[int] = None

        for peer_id in NODE_IDS:
            if peer_id == chosen_node:
                continue
            if not self._can_communicate(chosen_node, peer_id):
                continue

            peer = self.nodes[peer_id]
            if peer["term"] > leader_term:
                discovered_higher_term = max(discovered_higher_term or 0, peer["term"])
                continue

            peer["term"] = leader_term
            peer["role"] = "follower"
            peer["last_heartbeat"] = now
            self.node_logs[peer_id].append(
                {
                    "index": log_idx,
                    "term": leader_term,
                    "operation": operation,
                    "key": key,
                    "value": value,
                    "version": new_version,
                    "status": "uncommitted",
                    "timestamp": now,
                }
            )
            peer["replication_index"] = log_idx
            acks.append(peer_id)
            self._active_traffic_links.add(_link_key(chosen_node, peer_id))

            self._record_event(
                category="replication_acknowledged",
                node_id=peer_id,
                description=f"{NODE_LABELS[peer_id]} acknowledged {operation} '{key}' at log index {log_idx} (Term {leader_term}).",
                operation=operation,
                log_index=log_idx,
                term=leader_term,
            )

        log_entry["acks"] = acks

        if discovered_higher_term is not None:
            node["role"] = "follower"
            node["term"] = discovered_higher_term
            log_entry["status"] = "rolled_back"
            self.node_logs[chosen_node] = [
                e for e in self.node_logs[chosen_node] if e["index"] != log_idx
            ]
            self._persist()
            msg = (
                f"Write rejected: {NODE_LABELS[chosen_node]} discovered higher Term {discovered_higher_term} "
                f"and stepped down to follower."
            )
            self._record_event(
                "write_rejected", msg, node_id=chosen_node, operation=operation, log_index=log_idx, term=leader_term, success=False
            )
            raise ClusterOperationError(409, msg)

        # 7. Quorum Decision
        if len(acks) < QUORUM_SIZE:
            # Leave log_entry uncommitted on isolated node's log so uncommitted vs committed is observable,
            # NEVER apply to committed registry or advance commit_index!
            self._persist()
            msg = (
                f"Write rejected (quorum not reached): {NODE_LABELS[chosen_node]} received {len(acks)}/{QUORUM_SIZE} "
                f"acknowledgements. Entry #{log_idx} remains uncommitted and was NOT applied to the registry."
            )
            self._record_event(
                category="write_rejected",
                node_id=chosen_node,
                description=msg,
                operation=operation,
                log_index=log_idx,
                term=leader_term,
                success=False,
            )
            raise ClusterOperationError(503, msg)

        # 8. Commit across all ACKing nodes
        log_entry["status"] = "committed"
        self.committed_index = log_idx
        self.current_term = max(self.current_term, leader_term)

        for ack_node_id in acks:
            self.nodes[ack_node_id]["commit_index"] = log_idx
            self.nodes[ack_node_id]["replication_index"] = log_idx
            for local_entry in self.node_logs[ack_node_id]:
                if local_entry["index"] == log_idx:
                    local_entry["status"] = "committed"

            if operation == "DELETE":
                self.node_registries[ack_node_id].pop(key, None)
            else:
                self.node_registries[ack_node_id][key] = {
                    "key": key,
                    "value": value or "",
                    "version": new_version,
                    "commit_index": log_idx,
                    "term": leader_term,
                    "updated_at": now,
                    "updated_by_node": chosen_node,
                    "is_demo": is_demo,
                }

        self._persist()

        self._record_event(
            category="write_committed",
            node_id=chosen_node,
            description=(
                f"{operation} '{key}' committed at index {log_idx} (v{new_version}, Term {leader_term}) "
                f"with ACKs from {', '.join(NODE_LABELS[a] for a in acks)}."
            ),
            operation=operation,
            log_index=log_idx,
            term=leader_term,
        )

        entry_resp = None
        if operation != "DELETE":
            entry_resp = self._build_registry_entry_response(
                self.node_registries[chosen_node][key]
            )

        return WriteOperationResult(
            success=True,
            operation=operation,  # type: ignore[arg-type]
            key=key,
            value=value if operation != "DELETE" else None,
            version=new_version,
            commit_index=log_idx,
            log_index=log_idx,
            term=leader_term,
            leader_id=chosen_node,
            acks=acks,
            quorum_required=QUORUM_SIZE,
            message=f"{operation} '{key}' committed at index {log_idx} with {len(acks)}/{len(NODE_IDS)} ACKs.",
            entry=entry_resp,
        )

    def create_key(
        self,
        key: str,
        value: str,
        target_node_id: Optional[str] = None,
        expected_term: Optional[int] = None,
    ) -> WriteOperationResult:
        with self._lock:
            result = self._internal_write(
                operation="CREATE",
                key=key,
                value=value,
                target_node_id=target_node_id,
                expected_term=expected_term,
            )
            self._notify()
            return result

    def update_key(
        self,
        key: str,
        value: str,
        expected_version: Optional[int] = None,
        target_node_id: Optional[str] = None,
        expected_term: Optional[int] = None,
    ) -> WriteOperationResult:
        with self._lock:
            result = self._internal_write(
                operation="UPDATE",
                key=key,
                value=value,
                target_node_id=target_node_id,
                expected_term=expected_term,
                expected_version=expected_version,
            )
            self._notify()
            return result

    def delete_key(
        self,
        key: str,
        target_node_id: Optional[str] = None,
        expected_term: Optional[int] = None,
    ) -> WriteOperationResult:
        with self._lock:
            result = self._internal_write(
                operation="DELETE",
                key=key,
                value=None,
                target_node_id=target_node_id,
                expected_term=expected_term,
            )
            self._notify()
            return result

    def _build_registry_entry_response(self, item: Dict[str, Any]) -> RegistryEntryResponse:
        key = item["key"]
        replicated_nodes = [
            nid
            for nid in NODE_IDS
            if key in self.node_registries[nid]
            and self.node_registries[nid][key]["commit_index"] >= item["commit_index"]
            and self.node_registries[nid][key]["version"] == item["version"]
        ]
        active_leader = self._get_active_quorum_leader()
        all_online_and_connected = (
            all(self.nodes[nid]["status"] == "online" for nid in NODE_IDS)
            and not self._partition_active()
        )
        if len(replicated_nodes) == len(NODE_IDS) and all_online_and_connected:
            rep_status = "fully_replicated"
        elif active_leader and len(replicated_nodes) >= QUORUM_SIZE:
            rep_status = "quorum_committed"
        elif len(replicated_nodes) >= QUORUM_SIZE and not all_online_and_connected:
            rep_status = "quorum_committed"
        else:
            rep_status = "lagging"

        return RegistryEntryResponse(
            key=item["key"],
            value=item["value"],
            version=item["version"],
            commit_index=item["commit_index"],
            term=item["term"],
            updated_at=item["updated_at"],
            updated_by_node=item["updated_by_node"],
            replicated_nodes=replicated_nodes,
            replication_status=rep_status,  # type: ignore[arg-type]
            is_demo=item.get("is_demo", False),
        )

    def list_registry(
        self,
        search: Optional[str] = None,
        status_filter: Optional[str] = None,
    ) -> RegistryListResponse:
        with self._lock:
            snapshot = self._authoritative_registry_snapshot()
            entries = [self._build_registry_entry_response(item) for item in snapshot.values()]

            if search:
                q = search.strip().lower()
                entries = [
                    e for e in entries if q in e.key.lower() or q in e.value.lower()
                ]
            if status_filter and status_filter != "all":
                entries = [e for e in entries if e.replication_status == status_filter]

            entries.sort(key=lambda e: e.key)
            return RegistryListResponse(
                entries=entries,
                total=len(entries),
                committed_index=self.committed_index,
            )

    def get_registry_key(self, key: str) -> RegistryEntryResponse:
        with self._lock:
            snapshot = self._authoritative_registry_snapshot()
            if key not in snapshot:
                raise ClusterOperationError(404, f"Registry key '{key}' not found.")
            return self._build_registry_entry_response(snapshot[key])

    # ------------------------------------------------------------------
    # Node Failure & Recovery
    # ------------------------------------------------------------------
    def stop_node(self, node_id: str) -> NodeActionResult:
        with self._lock:
            if node_id not in self.nodes:
                raise ClusterOperationError(404, f"Unknown node '{node_id}'.")

            node = self.nodes[node_id]
            if node["status"] == "offline":
                raise ClusterOperationError(409, f"{NODE_LABELS[node_id]} is already offline.")

            was_leader = node["role"] == "leader"
            had_quorum_before = self._get_active_quorum_leader() is not None
            node["status"] = "offline"
            node["role"] = "follower"
            node["last_heartbeat"] = None

            self._record_event(
                category="node_stopped",
                node_id=node_id,
                description=f"{NODE_LABELS[node_id]} stopped (simulated crash/shutdown). Heartbeat halted.",
                term=node["term"],
            )

            election_msg = ""
            # Only trigger an automatic election if the leader just crashed or quorum just dropped
            if was_leader or (had_quorum_before and self._get_active_quorum_leader() is None):
                election_res = self._elect_leader_internal(
                    reason=f"Triggered by failure of {NODE_LABELS[node_id]}"
                )
                election_msg = f" {election_res.message}"

            self._persist()
            self._notify()
            active_leader = self._get_active_quorum_leader()
            return NodeActionResult(
                success=True,
                node_id=node_id,
                status="offline",
                role="follower",
                term=node["term"],
                current_leader=active_leader,
                message=f"{NODE_LABELS[node_id]} stopped.{election_msg}",
            )

    def restart_node(self, node_id: str) -> NodeActionResult:
        with self._lock:
            if node_id not in self.nodes:
                raise ClusterOperationError(404, f"Unknown node '{node_id}'.")

            node = self.nodes[node_id]
            if node["status"] == "online":
                raise ClusterOperationError(409, f"{NODE_LABELS[node_id]} is already online.")

            # Recovered nodes MUST rejoin as followers and never automatically reclaim leadership
            node["status"] = "online"
            node["role"] = "follower"
            node["last_heartbeat"] = _utc_now()

            self._record_event(
                category="node_restarted",
                node_id=node_id,
                description=f"{NODE_LABELS[node_id]} restarted and rejoined as follower.",
                term=node["term"],
            )

            synced = 0
            active_leader = self._get_active_quorum_leader()
            if active_leader and self._can_communicate(active_leader, node_id):
                synced = self._sync_follower_with_leader(node_id, active_leader)
                extra_msg = f" Synchronized {synced} committed entries from {NODE_LABELS[active_leader]}."
            elif active_leader is None:
                # Rejoining restored quorum in a previously quorum-less cluster
                election_res = self._elect_leader_internal(
                    reason=f"Quorum restored after {NODE_LABELS[node_id]} restarted"
                )
                active_leader = election_res.elected_leader
                extra_msg = f" {election_res.message}"
            else:
                extra_msg = " Node is online but partitioned from the active quorum leader."

            self._persist()
            self._notify()
            return NodeActionResult(
                success=True,
                node_id=node_id,
                status="online",
                role=node["role"],  # type: ignore[arg-type]
                term=node["term"],
                current_leader=active_leader,
                synced_entries=synced,
                message=f"{NODE_LABELS[node_id]} restarted.{extra_msg}",
            )

    # ------------------------------------------------------------------
    # Network Partition Simulation & Healing
    # ------------------------------------------------------------------
    def create_partition(
        self,
        isolate_node_id: Optional[str] = None,
        blocked_links: Optional[List[List[str]]] = None,
    ) -> PartitionResult:
        with self._lock:
            if isolate_node_id is None and not blocked_links:
                raise ClusterOperationError(
                    400, "Provide either isolate_node_id or blocked_links to create a partition."
                )

            pairs_to_sever: List[Tuple[str, str]] = []
            affected_descriptions: List[str] = []
            if isolate_node_id is not None:
                if isolate_node_id not in self.nodes:
                    raise ClusterOperationError(404, f"Unknown node '{isolate_node_id}'.")
                for pair in LINK_PAIRS:
                    if isolate_node_id in pair:
                        pairs_to_sever.append(pair)
                affected_descriptions.append(f"isolated {NODE_LABELS[isolate_node_id]}")

            if blocked_links:
                for pair_list in blocked_links:
                    if len(pair_list) != 2 or pair_list[0] == pair_list[1]:
                        raise ClusterOperationError(400, f"Invalid link pair: {pair_list}")
                    u, v = pair_list[0], pair_list[1]
                    if u not in self.nodes or v not in self.nodes:
                        raise ClusterOperationError(404, f"Unknown node in link pair: {pair_list}")
                    pair = _link_key(u, v)
                    if pair not in pairs_to_sever:
                        pairs_to_sever.append(pair)
                    affected_descriptions.append(f"severed {NODE_LABELS[u]}<->{NODE_LABELS[v]}")

            changed_count = sum(1 for pair in pairs_to_sever if self.links.get(pair, False))
            if changed_count == 0:
                raise ClusterOperationError(
                    409,
                    "Requested network partition is already active; no link state changed.",
                )

            had_quorum_before = self._get_active_quorum_leader() is not None
            for pair in pairs_to_sever:
                self.links[pair] = False

            self._record_event(
                category="partition_created",
                node_id=isolate_node_id,
                description=f"Network partition created: {'; '.join(affected_descriptions)}.",
                term=self.current_term,
            )

            # If active quorum leader lost quorum, trigger election in any surviving majority partition
            active_leader = self._get_active_quorum_leader()
            election_note = ""
            if active_leader is None and had_quorum_before:
                election_res = self._elect_leader_internal(
                    reason="Triggered after network partition isolated previous leader"
                )
                active_leader = election_res.elected_leader
                election_note = f" {election_res.message}"

            self._persist()
            self._notify()
            return PartitionResult(
                success=True,
                partition_active=self._partition_active(),
                links=self._build_links(),
                current_leader=active_leader,
                current_term=self.current_term,
                has_quorum=active_leader is not None,
                message=f"Partition applied ({'; '.join(affected_descriptions)}).{election_note}",
            )

    def heal_partitions(self) -> PartitionResult:
        with self._lock:
            was_active = self._partition_active()
            for pair in LINK_PAIRS:
                self.links[pair] = True

            self._record_event(
                category="partition_healed",
                description="All network partitions healed; full mesh connectivity restored.",
                term=self.current_term,
            )

            # Demote any stale leader whose term or commit index lags behind peers before reconciliation
            online_nodes = [nid for nid in NODE_IDS if self.nodes[nid]["status"] == "online"]
            if online_nodes:
                max_online_commit = max(self.nodes[nid]["commit_index"] for nid in online_nodes)
                for nid in online_nodes:
                    n = self.nodes[nid]
                    if n["role"] == "leader" and (
                        n["term"] < self.current_term or n["commit_index"] < max_online_commit
                    ):
                        n["role"] = "follower"
                        self._rollback_uncommitted_on_node(nid)

            active_leader = self._get_active_quorum_leader()
            if active_leader is None:
                election_res = self._elect_leader_internal(
                    reason="Triggered after network partitions healed"
                )
                active_leader = election_res.elected_leader
            else:
                self._rollback_uncommitted_on_node(active_leader)

            total_synced = 0
            if active_leader:
                for nid in NODE_IDS:
                    if nid != active_leader and self.nodes[nid]["status"] == "online":
                        total_synced += self._sync_follower_with_leader(nid, active_leader)

            self._persist()
            self._notify()
            msg = (
                f"All partitions healed. Active leader: "
                f"{NODE_LABELS[active_leader] if active_leader else 'None'}. "
                f"Synchronized {total_synced} entries across followers."
                if was_active
                else "Network links verified healthy (no active partition)."
            )
            return PartitionResult(
                success=True,
                partition_active=False,
                links=self._build_links(),
                current_leader=active_leader,
                current_term=self.current_term,
                has_quorum=active_leader is not None,
                message=msg,
            )

    # ------------------------------------------------------------------
    # Query & Inspection Views
    # ------------------------------------------------------------------
    def _build_links(self) -> List[NetworkLink]:
        return [
            NetworkLink(
                source=u,
                target=v,
                connected=self.links[(u, v)],
                active_traffic=(u, v) in self._active_traffic_links,
            )
            for (u, v) in LINK_PAIRS
        ]

    def _build_node_state(self, node_id: str, active_leader: Optional[str]) -> NodeState:
        node = self.nodes[node_id]
        reachable = self._reachable_online_nodes(node_id)
        has_q = len(reachable) >= QUORUM_SIZE
        connectivity = {
            peer: (peer in reachable)
            for peer in NODE_IDS
            if peer != node_id
        }
        is_stale_leader = (
            node["status"] == "online"
            and node["role"] == "leader"
            and (not has_q or (active_leader is not None and active_leader != node_id))
        )
        uncommitted_count = sum(
            1 for e in self.node_logs[node_id] if e["status"] == "uncommitted"
        )
        local_reg = {
            k: LocalRegistryItem(**v) for k, v in self.node_registries[node_id].items()
        }
        lag = max(0, self.committed_index - node["commit_index"])

        return NodeState(
            node_id=node["node_id"],
            label=node["label"],
            status=node["status"],
            role=node["role"],
            term=node["term"],
            last_heartbeat=node["last_heartbeat"],
            replication_index=node["replication_index"],
            commit_index=node["commit_index"],
            has_quorum=has_q,
            is_stale_leader=is_stale_leader,
            reachable_nodes=reachable,
            connectivity=connectivity,
            local_registry=local_reg,
            uncommitted_count=uncommitted_count,
            lag=lag,
        )

    def get_overview(self) -> ClusterOverview:
        with self._lock:
            active_leader = self._get_active_quorum_leader()
            node_states = [self._build_node_state(nid, active_leader) for nid in NODE_IDS]

            healthy_nodes = sum(1 for n in node_states if n.status == "online")
            failed_nodes = len(node_states) - healthy_nodes
            has_quorum = active_leader is not None
            partition_active = self._partition_active()
            any_lag_or_uncommitted = any(
                n.lag > 0 or n.uncommitted_count > 0 for n in node_states
            )

            if not has_quorum:
                cluster_health = "no_quorum" if healthy_nodes > 0 else "critical"
            elif failed_nodes > 0 or partition_active:
                cluster_health = "degraded"
            elif any_lag_or_uncommitted:
                cluster_health = "recovering"
            else:
                cluster_health = "healthy"

            if not has_quorum:
                replication_health = "unavailable"
            elif any(n.status == "online" and (n.lag > 0 or n.uncommitted_count > 0) for n in node_states):
                replication_health = "lagging"
            elif failed_nodes > 0 or partition_active:
                replication_health = "degraded"
            else:
                replication_health = "synced"

            total_keys = len(self._authoritative_registry_snapshot())

            return ClusterOverview(
                cluster_health=cluster_health,  # type: ignore[arg-type]
                replication_health=replication_health,  # type: ignore[arg-type]
                total_nodes=len(NODE_IDS),
                healthy_nodes=healthy_nodes,
                failed_nodes=failed_nodes,
                quorum_size=QUORUM_SIZE,
                has_quorum=has_quorum,
                current_leader=active_leader,
                current_leader_label=NODE_LABELS[active_leader] if active_leader else None,
                current_term=self.current_term,
                committed_index=self.committed_index,
                latest_log_index=self.latest_log_index,
                total_keys=total_keys,
                partition_active=self._partition_active(),
                links=self._build_links(),
                nodes=node_states,
            )

    def get_node_detail(self, node_id: str) -> NodeState:
        with self._lock:
            if node_id not in self.nodes:
                raise ClusterOperationError(404, f"Unknown node '{node_id}'.")
            active_leader = self._get_active_quorum_leader()
            return self._build_node_state(node_id, active_leader)

    def get_replication_status(self) -> ReplicationStatusResponse:
        with self._lock:
            active_leader = self._get_active_quorum_leader()
            nodes_rep = []
            for nid in NODE_IDS:
                n = self.nodes[nid]
                uncomm = sum(1 for e in self.node_logs[nid] if e["status"] == "uncommitted")
                lag = max(0, self.committed_index - n["commit_index"])
                nodes_rep.append(
                    NodeReplicationStatus(
                        node_id=nid,
                        label=n["label"],
                        status=n["status"],
                        role=n["role"],
                        term=n["term"],
                        replication_index=n["replication_index"],
                        commit_index=n["commit_index"],
                        lag=lag,
                        uncommitted_entries=uncomm,
                        synced=(n["status"] == "online" and lag == 0 and uncomm == 0),
                    )
                )

            all_logs = [LogEntryResponse(**e) for e in reversed(self.log_entries[-100:])]
            uncommitted = [LogEntryResponse(**e) for e in reversed(self.log_entries) if e["status"] == "uncommitted"]

            return ReplicationStatusResponse(
                committed_index=self.committed_index,
                latest_log_index=self.latest_log_index,
                quorum_size=QUORUM_SIZE,
                has_quorum=active_leader is not None,
                current_leader=active_leader,
                current_term=self.current_term,
                nodes=nodes_rep,
                log_entries=all_logs,
                uncommitted_entries=uncommitted,
            )

    def get_events(
        self,
        limit: int = 100,
        category: Optional[str] = None,
        node_id: Optional[str] = None,
    ) -> EventListResponse:
        events_raw, total = self.storage.get_events(
            limit=limit, category=category, node_id=node_id
        )
        return EventListResponse(
            events=[ClusterEventResponse(**e) for e in events_raw],
            total=total,
        )
