"""SQLite persistence layer for the Distributed Configuration & Registry Simulator."""

import json
import sqlite3
from contextlib import contextmanager
from pathlib import Path
from typing import Any, Dict, Iterator, List, Optional, Tuple


class ClusterStorage:
    """Thread-safe SQLite storage helper (called under ClusterManager lock)."""

    def __init__(self, db_path: Path) -> None:
        self.db_path = db_path
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        self._init_schema()

    def _connect(self) -> sqlite3.Connection:
        conn = sqlite3.connect(str(self.db_path), check_same_thread=False, timeout=10.0)
        conn.row_factory = sqlite3.Row
        return conn

    @contextmanager
    def _tx(self) -> Iterator[sqlite3.Connection]:
        conn = self._connect()
        try:
            yield conn
            conn.commit()
        except Exception:
            conn.rollback()
            raise
        finally:
            conn.close()

    def _init_schema(self) -> None:
        with self._tx() as conn:
            conn.execute("PRAGMA journal_mode=WAL;")
            conn.execute("PRAGMA foreign_keys=ON;")
            conn.executescript(
                """
                CREATE TABLE IF NOT EXISTS cluster_meta (
                    meta_key TEXT PRIMARY KEY,
                    meta_value TEXT NOT NULL
                );

                CREATE TABLE IF NOT EXISTS nodes (
                    node_id TEXT PRIMARY KEY,
                    label TEXT NOT NULL,
                    status TEXT NOT NULL,
                    role TEXT NOT NULL,
                    term INTEGER NOT NULL,
                    last_heartbeat TEXT,
                    replication_index INTEGER NOT NULL,
                    commit_index INTEGER NOT NULL
                );

                CREATE TABLE IF NOT EXISTS network_links (
                    source TEXT NOT NULL,
                    target TEXT NOT NULL,
                    connected INTEGER NOT NULL,
                    PRIMARY KEY (source, target)
                );

                CREATE TABLE IF NOT EXISTS log_entries (
                    idx INTEGER PRIMARY KEY,
                    term INTEGER NOT NULL,
                    operation TEXT NOT NULL,
                    key TEXT NOT NULL,
                    value TEXT,
                    version INTEGER NOT NULL,
                    status TEXT NOT NULL,
                    acks_json TEXT NOT NULL,
                    leader_id TEXT NOT NULL,
                    timestamp TEXT NOT NULL
                );

                CREATE TABLE IF NOT EXISTS node_logs (
                    node_id TEXT NOT NULL,
                    idx INTEGER NOT NULL,
                    term INTEGER NOT NULL,
                    operation TEXT NOT NULL,
                    key TEXT NOT NULL,
                    value TEXT,
                    version INTEGER NOT NULL,
                    status TEXT NOT NULL,
                    timestamp TEXT NOT NULL,
                    PRIMARY KEY (node_id, idx)
                );

                CREATE TABLE IF NOT EXISTS node_registry (
                    node_id TEXT NOT NULL,
                    key TEXT NOT NULL,
                    value TEXT NOT NULL,
                    version INTEGER NOT NULL,
                    commit_index INTEGER NOT NULL,
                    term INTEGER NOT NULL,
                    updated_at TEXT NOT NULL,
                    updated_by_node TEXT NOT NULL,
                    is_demo INTEGER NOT NULL DEFAULT 0,
                    PRIMARY KEY (node_id, key)
                );

                CREATE TABLE IF NOT EXISTS events (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    timestamp TEXT NOT NULL,
                    category TEXT NOT NULL,
                    node_id TEXT,
                    description TEXT NOT NULL,
                    operation TEXT,
                    log_index INTEGER,
                    term INTEGER,
                    success INTEGER NOT NULL DEFAULT 1
                );
                """
            )

    def has_cluster_state(self) -> bool:
        with self._tx() as conn:
            row = conn.execute("SELECT COUNT(*) AS cnt FROM nodes").fetchone()
            return bool(row and row["cnt"] == 3)

    def save_full_state(
        self,
        meta: Dict[str, Any],
        nodes: List[Dict[str, Any]],
        links: List[Tuple[str, str, bool]],
        log_entries: List[Dict[str, Any]],
        node_logs: Dict[str, List[Dict[str, Any]]],
        node_registries: Dict[str, Dict[str, Dict[str, Any]]],
    ) -> None:
        with self._tx() as conn:
            conn.execute("DELETE FROM cluster_meta")
            for k, v in meta.items():
                conn.execute(
                    "INSERT INTO cluster_meta (meta_key, meta_value) VALUES (?, ?)",
                    (k, json.dumps(v)),
                )

            conn.execute("DELETE FROM nodes")
            for node in nodes:
                conn.execute(
                    """
                    INSERT INTO nodes (
                        node_id, label, status, role, term, last_heartbeat, replication_index, commit_index
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        node["node_id"],
                        node["label"],
                        node["status"],
                        node["role"],
                        node["term"],
                        node["last_heartbeat"],
                        node["replication_index"],
                        node["commit_index"],
                    ),
                )

            conn.execute("DELETE FROM network_links")
            for src, dst, connected in links:
                conn.execute(
                    "INSERT INTO network_links (source, target, connected) VALUES (?, ?, ?)",
                    (src, dst, 1 if connected else 0),
                )

            conn.execute("DELETE FROM log_entries")
            for entry in log_entries:
                conn.execute(
                    """
                    INSERT INTO log_entries (
                        idx, term, operation, key, value, version, status, acks_json, leader_id, timestamp
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        entry["index"],
                        entry["term"],
                        entry["operation"],
                        entry["key"],
                        entry["value"],
                        entry["version"],
                        entry["status"],
                        json.dumps(entry["acks"]),
                        entry["leader_id"],
                        entry["timestamp"],
                    ),
                )

            conn.execute("DELETE FROM node_logs")
            for node_id, entries in node_logs.items():
                for entry in entries:
                    conn.execute(
                        """
                        INSERT INTO node_logs (
                            node_id, idx, term, operation, key, value, version, status, timestamp
                        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                        """,
                        (
                            node_id,
                            entry["index"],
                            entry["term"],
                            entry["operation"],
                            entry["key"],
                            entry["value"],
                            entry["version"],
                            entry["status"],
                            entry["timestamp"],
                        ),
                    )

            conn.execute("DELETE FROM node_registry")
            for node_id, kv_map in node_registries.items():
                for key, item in kv_map.items():
                    conn.execute(
                        """
                        INSERT INTO node_registry (
                            node_id, key, value, version, commit_index, term, updated_at, updated_by_node, is_demo
                        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                        """,
                        (
                            node_id,
                            key,
                            item["value"],
                            item["version"],
                            item["commit_index"],
                            item["term"],
                            item["updated_at"],
                            item["updated_by_node"],
                            1 if item.get("is_demo", False) else 0,
                        ),
                    )

    def load_full_state(self) -> Dict[str, Any]:
        with self._tx() as conn:
            meta: Dict[str, Any] = {}
            for row in conn.execute("SELECT meta_key, meta_value FROM cluster_meta"):
                meta[row["meta_key"]] = json.loads(row["meta_value"])

            nodes = [
                dict(row)
                for row in conn.execute("SELECT * FROM nodes ORDER BY node_id ASC")
            ]

            links = [
                (row["source"], row["target"], bool(row["connected"]))
                for row in conn.execute("SELECT source, target, connected FROM network_links")
            ]

            log_entries: List[Dict[str, Any]] = []
            for row in conn.execute("SELECT * FROM log_entries ORDER BY idx ASC"):
                log_entries.append(
                    {
                        "index": row["idx"],
                        "term": row["term"],
                        "operation": row["operation"],
                        "key": row["key"],
                        "value": row["value"],
                        "version": row["version"],
                        "status": row["status"],
                        "acks": json.loads(row["acks_json"]),
                        "leader_id": row["leader_id"],
                        "timestamp": row["timestamp"],
                    }
                )

            node_logs: Dict[str, List[Dict[str, Any]]] = {}
            for row in conn.execute("SELECT * FROM node_logs ORDER BY node_id ASC, idx ASC"):
                node_logs.setdefault(row["node_id"], []).append(
                    {
                        "index": row["idx"],
                        "term": row["term"],
                        "operation": row["operation"],
                        "key": row["key"],
                        "value": row["value"],
                        "version": row["version"],
                        "status": row["status"],
                        "timestamp": row["timestamp"],
                    }
                )

            node_registries: Dict[str, Dict[str, Dict[str, Any]]] = {}
            for row in conn.execute("SELECT * FROM node_registry ORDER BY node_id ASC, key ASC"):
                node_registries.setdefault(row["node_id"], {})[row["key"]] = {
                    "key": row["key"],
                    "value": row["value"],
                    "version": row["version"],
                    "commit_index": row["commit_index"],
                    "term": row["term"],
                    "updated_at": row["updated_at"],
                    "updated_by_node": row["updated_by_node"],
                    "is_demo": bool(row["is_demo"]),
                }

            return {
                "meta": meta,
                "nodes": nodes,
                "links": links,
                "log_entries": log_entries,
                "node_logs": node_logs,
                "node_registries": node_registries,
            }

    def update_heartbeats(self, nodes: List[Dict[str, Any]]) -> None:
        """Persist lightweight heartbeat/term/role updates without rewriting logs or KV stores."""
        with self._tx() as conn:
            for node in nodes:
                conn.execute(
                    """
                    UPDATE nodes
                    SET last_heartbeat = ?, term = ?, role = ?
                    WHERE node_id = ?
                    """,
                    (
                        node["last_heartbeat"],
                        node["term"],
                        node["role"],
                        node["node_id"],
                    ),
                )

    def append_event(
        self,
        timestamp: str,
        category: str,
        node_id: Optional[str],
        description: str,
        operation: Optional[str] = None,
        log_index: Optional[int] = None,
        term: Optional[int] = None,
        success: bool = True,
    ) -> Dict[str, Any]:
        with self._tx() as conn:
            cursor = conn.execute(
                """
                INSERT INTO events (
                    timestamp, category, node_id, description, operation, log_index, term, success
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    timestamp,
                    category,
                    node_id,
                    description,
                    operation,
                    log_index,
                    term,
                    1 if success else 0,
                ),
            )
            event_id = int(cursor.lastrowid)
        return {
            "id": event_id,
            "timestamp": timestamp,
            "category": category,
            "node_id": node_id,
            "description": description,
            "operation": operation,
            "index": log_index,
            "term": term,
            "success": success,
        }

    def get_events(
        self,
        limit: int = 100,
        category: Optional[str] = None,
        node_id: Optional[str] = None,
    ) -> Tuple[List[Dict[str, Any]], int]:
        where_clauses: List[str] = []
        params: List[Any] = []
        if category:
            where_clauses.append("category = ?")
            params.append(category)
        if node_id:
            where_clauses.append("node_id = ?")
            params.append(node_id)

        where_sql = f"WHERE {' AND '.join(where_clauses)}" if where_clauses else ""

        with self._tx() as conn:
            total_row = conn.execute(
                f"SELECT COUNT(*) AS cnt FROM events {where_sql}", params
            ).fetchone()
            total = int(total_row["cnt"]) if total_row else 0

            rows = conn.execute(
                f"SELECT * FROM events {where_sql} ORDER BY id DESC LIMIT ?",
                params + [limit],
            ).fetchall()

        events = [
            {
                "id": row["id"],
                "timestamp": row["timestamp"],
                "category": row["category"],
                "node_id": row["node_id"],
                "description": row["description"],
                "operation": row["operation"],
                "index": row["log_index"],
                "term": row["term"],
                "success": bool(row["success"]),
            }
            for row in rows
        ]
        return events, total
