"""Durable per-node Raft storage engine combining an fsync'd Write-Ahead Log,
atomic checksummed snapshots, and SQLite WAL state persistence.
"""

from __future__ import annotations

import hashlib
import json
import os
import sqlite3
from contextlib import contextmanager
from pathlib import Path
from typing import Any, Dict, Iterator, List, Optional, Tuple


class StorageCorruptionError(RuntimeError):
    """Raised when WAL or snapshot integrity verification fails."""


def _sha256_text(payload: str) -> str:
    return hashlib.sha256(payload.encode("utf-8")).hexdigest()


def _canonical_json(obj: Any) -> str:
    return json.dumps(obj, sort_keys=True, separators=(",", ":"))


class DurableNodeStorage:
    """Independent durable storage for a single Raft node.

    Files inside `node_dir`:
    - `raft.wal`: Append-only newline-delimited JSON records with SHA-256 checksums + fsync.
    - `snapshot.json`: Atomic temp-write + rename snapshot file with SHA-256 checksum.
    - `node_state.db`: SQLite WAL database storing consensus metadata, log entries,
      materialized KV state machine, idempotency cache, and local audit events.
    """

    def __init__(self, node_id: str, base_dir: Path) -> None:
        self.node_id = node_id
        self.node_dir = base_dir / node_id
        self.node_dir.mkdir(parents=True, exist_ok=True)
        self.wal_path = self.node_dir / "raft.wal"
        self.snapshot_path = self.node_dir / "snapshot.json"
        self.db_path = self.node_dir / "node_state.db"
        self._init_db()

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

    def _init_db(self) -> None:
        with self._tx() as conn:
            conn.execute("PRAGMA journal_mode=WAL;")
            conn.execute("PRAGMA synchronous=FULL;")
            conn.executescript(
                """
                CREATE TABLE IF NOT EXISTS raft_meta (
                    id INTEGER PRIMARY KEY CHECK (id = 1),
                    current_term INTEGER NOT NULL DEFAULT 0,
                    voted_for TEXT,
                    commit_index INTEGER NOT NULL DEFAULT 0,
                    last_applied INTEGER NOT NULL DEFAULT 0,
                    snapshot_index INTEGER NOT NULL DEFAULT 0,
                    snapshot_term INTEGER NOT NULL DEFAULT 0
                );

                INSERT OR IGNORE INTO raft_meta (
                    id, current_term, voted_for, commit_index, last_applied, snapshot_index, snapshot_term
                ) VALUES (1, 0, NULL, 0, 0, 0, 0);

                CREATE TABLE IF NOT EXISTS raft_log (
                    idx INTEGER PRIMARY KEY,
                    term INTEGER NOT NULL,
                    command_type TEXT NOT NULL,
                    key TEXT NOT NULL,
                    value TEXT,
                    version INTEGER NOT NULL,
                    idempotency_key TEXT,
                    is_demo INTEGER NOT NULL DEFAULT 0,
                    timestamp TEXT NOT NULL,
                    checksum TEXT NOT NULL
                );

                CREATE TABLE IF NOT EXISTS kv_state (
                    key TEXT PRIMARY KEY,
                    value TEXT NOT NULL,
                    version INTEGER NOT NULL,
                    commit_index INTEGER NOT NULL,
                    term INTEGER NOT NULL,
                    updated_at TEXT NOT NULL,
                    updated_by_node TEXT NOT NULL,
                    is_demo INTEGER NOT NULL DEFAULT 0
                );

                CREATE TABLE IF NOT EXISTS idempotency_cache (
                    idempotency_key TEXT PRIMARY KEY,
                    commit_index INTEGER NOT NULL,
                    response_json TEXT NOT NULL,
                    created_at TEXT NOT NULL
                );

                CREATE TABLE IF NOT EXISTS node_events (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    timestamp TEXT NOT NULL,
                    category TEXT NOT NULL,
                    description TEXT NOT NULL,
                    term INTEGER,
                    log_index INTEGER,
                    success INTEGER NOT NULL DEFAULT 1
                );
                """
            )

    def _append_wal_record(self, record_type: str, payload: Dict[str, Any]) -> None:
        """Append a checksummed record to `raft.wal` and fsync to disk."""
        body = {"type": record_type, "payload": payload}
        raw_body = _canonical_json(body)
        frame = {"checksum": _sha256_text(raw_body), "body": body}
        line = json.dumps(frame, separators=(",", ":")) + "\n"
        fd = os.open(str(self.wal_path), os.O_WRONLY | os.O_CREAT | os.O_APPEND, 0o644)
        try:
            os.write(fd, line.encode("utf-8"))
            os.fsync(fd)
        finally:
            os.close(fd)

    def verify_integrity(self) -> Dict[str, Any]:
        """Validate WAL frames, log entry checksums, and snapshot checksum."""
        wal_records = 0
        if self.wal_path.exists():
            with self.wal_path.open("r", encoding="utf-8") as fh:
                for line_no, line in enumerate(fh, start=1):
                    stripped = line.strip()
                    if not stripped:
                        continue
                    try:
                        frame = json.loads(stripped)
                        expected = _sha256_text(_canonical_json(frame["body"]))
                    except Exception as exc:
                        raise StorageCorruptionError(
                            f"Corrupt WAL JSON at line {line_no} in {self.wal_path}: {exc}"
                        ) from exc
                    if frame.get("checksum") != expected:
                        raise StorageCorruptionError(
                            f"WAL checksum mismatch at line {line_no} in {self.wal_path}"
                        )
                    wal_records += 1

        snapshot_valid = True
        if self.snapshot_path.exists():
            snap = self.load_snapshot()
            if snap is None:
                snapshot_valid = False

        with self._tx() as conn:
            rows = conn.execute("SELECT * FROM raft_log ORDER BY idx ASC").fetchall()
            for row in rows:
                expected = self.compute_entry_checksum(
                    index=row["idx"],
                    term=row["term"],
                    command_type=row["command_type"],
                    key=row["key"],
                    value=row["value"],
                    version=row["version"],
                    idempotency_key=row["idempotency_key"],
                )
                if row["checksum"] != expected:
                    raise StorageCorruptionError(
                        f"Log checksum mismatch at index {row['idx']} on {self.node_id}"
                    )

        return {
            "wal_records": wal_records,
            "log_entries_verified": len(rows),
            "snapshot_valid": snapshot_valid,
        }

    @staticmethod
    def compute_entry_checksum(
        index: int,
        term: int,
        command_type: str,
        key: str,
        value: Optional[str],
        version: int,
        idempotency_key: Optional[str],
    ) -> str:
        raw = _canonical_json(
            {
                "index": index,
                "term": term,
                "command_type": command_type,
                "key": key,
                "value": value,
                "version": version,
                "idempotency_key": idempotency_key,
            }
        )
        return _sha256_text(raw)

    def load_state(self) -> Dict[str, Any]:
        """Verify integrity and load persisted Raft metadata, log, KV state, and snapshot."""
        self.verify_integrity()
        with self._tx() as conn:
            meta_row = conn.execute("SELECT * FROM raft_meta WHERE id = 1").fetchone()
            meta = dict(meta_row)

            log_rows = conn.execute("SELECT * FROM raft_log ORDER BY idx ASC").fetchall()
            log_entries = [
                {
                    "index": r["idx"],
                    "term": r["term"],
                    "command_type": r["command_type"],
                    "key": r["key"],
                    "value": r["value"],
                    "version": r["version"],
                    "idempotency_key": r["idempotency_key"],
                    "is_demo": bool(r["is_demo"]),
                    "timestamp": r["timestamp"],
                    "checksum": r["checksum"],
                }
                for r in log_rows
            ]

            kv_rows = conn.execute("SELECT * FROM kv_state ORDER BY key ASC").fetchall()
            kv_state = {
                r["key"]: {
                    "key": r["key"],
                    "value": r["value"],
                    "version": r["version"],
                    "commit_index": r["commit_index"],
                    "term": r["term"],
                    "updated_at": r["updated_at"],
                    "updated_by_node": r["updated_by_node"],
                    "is_demo": bool(r["is_demo"]),
                }
                for r in kv_rows
            }

            idem_rows = conn.execute("SELECT * FROM idempotency_cache").fetchall()
            idempotency_cache = {
                r["idempotency_key"]: json.loads(r["response_json"]) for r in idem_rows
            }

        snapshot = self.load_snapshot() if self.snapshot_path.exists() else None
        return {
            "meta": meta,
            "log": log_entries,
            "kv_state": kv_state,
            "idempotency_cache": idempotency_cache,
            "snapshot": snapshot,
        }

    def save_meta(
        self,
        current_term: int,
        voted_for: Optional[str],
        commit_index: int,
        last_applied: int,
        snapshot_index: int,
        snapshot_term: int,
        write_wal: bool = True,
    ) -> None:
        if write_wal:
            self._append_wal_record(
                "meta",
                {
                    "current_term": current_term,
                    "voted_for": voted_for,
                    "commit_index": commit_index,
                    "last_applied": last_applied,
                    "snapshot_index": snapshot_index,
                    "snapshot_term": snapshot_term,
                },
            )
        with self._tx() as conn:
            conn.execute(
                """
                UPDATE raft_meta
                SET current_term = ?, voted_for = ?, commit_index = ?, last_applied = ?,
                    snapshot_index = ?, snapshot_term = ?
                WHERE id = 1
                """,
                (
                    current_term,
                    voted_for,
                    commit_index,
                    last_applied,
                    snapshot_index,
                    snapshot_term,
                ),
            )

    def replace_log_from_index(self, from_index: int, new_entries: List[Dict[str, Any]]) -> None:
        """Truncate conflicting suffix >= from_index and append new entries atomically."""
        self._append_wal_record(
            "replace_log",
            {"from_index": from_index, "entries": new_entries},
        )
        with self._tx() as conn:
            conn.execute("DELETE FROM raft_log WHERE idx >= ?", (from_index,))
            for e in new_entries:
                checksum = e.get("checksum") or self.compute_entry_checksum(
                    index=e["index"],
                    term=e["term"],
                    command_type=e["command_type"],
                    key=e["key"],
                    value=e.get("value"),
                    version=e["version"],
                    idempotency_key=e.get("idempotency_key"),
                )
                conn.execute(
                    """
                    INSERT INTO raft_log (
                        idx, term, command_type, key, value, version, idempotency_key, is_demo, timestamp, checksum
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        e["index"],
                        e["term"],
                        e["command_type"],
                        e["key"],
                        e.get("value"),
                        e["version"],
                        e.get("idempotency_key"),
                        1 if e.get("is_demo", False) else 0,
                        e["timestamp"],
                        checksum,
                    ),
                )

    def append_log_entry(self, entry: Dict[str, Any]) -> None:
        checksum = entry.get("checksum") or self.compute_entry_checksum(
            index=entry["index"],
            term=entry["term"],
            command_type=entry["command_type"],
            key=entry["key"],
            value=entry.get("value"),
            version=entry["version"],
            idempotency_key=entry.get("idempotency_key"),
        )
        entry["checksum"] = checksum
        self._append_wal_record("append_log", entry)
        with self._tx() as conn:
            conn.execute(
                """
                INSERT OR REPLACE INTO raft_log (
                    idx, term, command_type, key, value, version, idempotency_key, is_demo, timestamp, checksum
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    entry["index"],
                    entry["term"],
                    entry["command_type"],
                    entry["key"],
                    entry.get("value"),
                    entry["version"],
                    entry.get("idempotency_key"),
                    1 if entry.get("is_demo", False) else 0,
                    entry["timestamp"],
                    checksum,
                ),
            )

    def save_kv_and_applied(
        self,
        kv_state: Dict[str, Dict[str, Any]],
        commit_index: int,
        last_applied: int,
        idempotency_records: Optional[List[Tuple[str, int, Dict[str, Any], str]]] = None,
    ) -> None:
        with self._tx() as conn:
            conn.execute("DELETE FROM kv_state")
            for k, item in kv_state.items():
                conn.execute(
                    """
                    INSERT INTO kv_state (
                        key, value, version, commit_index, term, updated_at, updated_by_node, is_demo
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        k,
                        item["value"],
                        item["version"],
                        item["commit_index"],
                        item["term"],
                        item["updated_at"],
                        item["updated_by_node"],
                        1 if item.get("is_demo", False) else 0,
                    ),
                )
            conn.execute(
                "UPDATE raft_meta SET commit_index = ?, last_applied = ? WHERE id = 1",
                (commit_index, last_applied),
            )
            if idempotency_records:
                for idem_key, idx, resp_obj, created_at in idempotency_records:
                    conn.execute(
                        """
                        INSERT OR REPLACE INTO idempotency_cache (
                            idempotency_key, commit_index, response_json, created_at
                        ) VALUES (?, ?, ?, ?)
                        """,
                        (idem_key, idx, json.dumps(resp_obj), created_at),
                    )

    def save_snapshot_and_compact(
        self,
        last_included_index: int,
        last_included_term: int,
        kv_state: Dict[str, Dict[str, Any]],
        idempotency_cache: Dict[str, Dict[str, Any]],
        current_term: int,
        voted_for: Optional[str],
        commit_index: int,
        last_applied: int,
    ) -> Dict[str, Any]:
        """Atomically write snapshot to disk, compact old WAL/log entries <= snapshot_index."""
        payload = {
            "last_included_index": last_included_index,
            "last_included_term": last_included_term,
            "kv_state": kv_state,
            "idempotency_cache": idempotency_cache,
        }
        checksum = _sha256_text(_canonical_json(payload))
        snap_doc = {"checksum": checksum, "payload": payload}

        tmp_path = self.snapshot_path.with_suffix(".tmp")
        with tmp_path.open("w", encoding="utf-8") as fh:
            fh.write(json.dumps(snap_doc, separators=(",", ":")))
            fh.flush()
            os.fsync(fh.fileno())
        os.replace(str(tmp_path), str(self.snapshot_path))

        # Compact log entries up to last_included_index in SQLite and rotate WAL cleanly
        with self._tx() as conn:
            conn.execute("DELETE FROM raft_log WHERE idx <= ?", (last_included_index,))
            conn.execute(
                """
                UPDATE raft_meta
                SET current_term = ?, voted_for = ?, commit_index = ?, last_applied = ?,
                    snapshot_index = ?, snapshot_term = ?
                WHERE id = 1
                """,
                (
                    current_term,
                    voted_for,
                    commit_index,
                    last_applied,
                    last_included_index,
                    last_included_term,
                ),
            )
            remaining = [dict(r) for r in conn.execute("SELECT * FROM raft_log ORDER BY idx ASC").fetchall()]

        # Rewrite compacted WAL atomically so WAL stays bounded after snapshot
        tmp_wal = self.wal_path.with_suffix(".wal.tmp")
        with tmp_wal.open("w", encoding="utf-8") as fh:
            meta_body = {
                "type": "snapshot_anchor",
                "payload": {
                    "current_term": current_term,
                    "voted_for": voted_for,
                    "snapshot_index": last_included_index,
                    "snapshot_term": last_included_term,
                },
            }
            meta_frame = {"checksum": _sha256_text(_canonical_json(meta_body)), "body": meta_body}
            fh.write(json.dumps(meta_frame, separators=(",", ":")) + "\n")
            for row in remaining:
                entry_obj = {
                    "index": row["idx"],
                    "term": row["term"],
                    "command_type": row["command_type"],
                    "key": row["key"],
                    "value": row["value"],
                    "version": row["version"],
                    "idempotency_key": row["idempotency_key"],
                    "is_demo": bool(row["is_demo"]),
                    "timestamp": row["timestamp"],
                    "checksum": row["checksum"],
                }
                entry_body = {"type": "append_log", "payload": entry_obj}
                entry_frame = {"checksum": _sha256_text(_canonical_json(entry_body)), "body": entry_body}
                fh.write(json.dumps(entry_frame, separators=(",", ":")) + "\n")
            fh.flush()
            os.fsync(fh.fileno())
        os.replace(str(tmp_wal), str(self.wal_path))
        return snap_doc

    def load_snapshot(self) -> Optional[Dict[str, Any]]:
        if not self.snapshot_path.exists():
            return None
        try:
            doc = json.loads(self.snapshot_path.read_text(encoding="utf-8"))
            expected = _sha256_text(_canonical_json(doc["payload"]))
        except Exception as exc:
            raise StorageCorruptionError(f"Corrupt snapshot file {self.snapshot_path}: {exc}") from exc
        if doc.get("checksum") != expected:
            raise StorageCorruptionError(f"Snapshot checksum mismatch in {self.snapshot_path}")
        return doc

    def restore_from_snapshot(self, snap_doc: Dict[str, Any], current_term: int, voted_for: Optional[str]) -> Dict[str, Any]:
        expected = _sha256_text(_canonical_json(snap_doc["payload"]))
        if snap_doc.get("checksum") != expected:
            raise StorageCorruptionError("Installed snapshot failed checksum verification.")
        payload = snap_doc["payload"]
        idx = int(payload["last_included_index"])
        term = int(payload["last_included_term"])
        kv_state = payload["kv_state"]
        idem_cache = payload.get("idempotency_cache", {})

        tmp_path = self.snapshot_path.with_suffix(".tmp")
        with tmp_path.open("w", encoding="utf-8") as fh:
            fh.write(json.dumps(snap_doc, separators=(",", ":")))
            fh.flush()
            os.fsync(fh.fileno())
        os.replace(str(tmp_path), str(self.snapshot_path))

        with self._tx() as conn:
            conn.execute("DELETE FROM raft_log WHERE idx <= ?", (idx,))
            conn.execute("DELETE FROM kv_state")
            for k, item in kv_state.items():
                conn.execute(
                    """
                    INSERT INTO kv_state (
                        key, value, version, commit_index, term, updated_at, updated_by_node, is_demo
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        k,
                        item["value"],
                        item["version"],
                        item["commit_index"],
                        item["term"],
                        item["updated_at"],
                        item["updated_by_node"],
                        1 if item.get("is_demo", False) else 0,
                    ),
                )
            conn.execute("DELETE FROM idempotency_cache")
            for ik, resp in idem_cache.items():
                conn.execute(
                    "INSERT INTO idempotency_cache (idempotency_key, commit_index, response_json, created_at) VALUES (?, ?, ?, ?)",
                    (ik, idx, json.dumps(resp), resp.get("timestamp", "")),
                )
            conn.execute(
                """
                UPDATE raft_meta
                SET current_term = ?, voted_for = ?, commit_index = ?, last_applied = ?,
                    snapshot_index = ?, snapshot_term = ?
                WHERE id = 1
                """,
                (current_term, voted_for, idx, idx, idx, term),
            )
        return payload

    def append_event(
        self,
        timestamp: str,
        category: str,
        description: str,
        term: Optional[int] = None,
        log_index: Optional[int] = None,
        success: bool = True,
    ) -> Dict[str, Any]:
        with self._tx() as conn:
            cur = conn.execute(
                """
                INSERT INTO node_events (timestamp, category, description, term, log_index, success)
                VALUES (?, ?, ?, ?, ?, ?)
                """,
                (timestamp, category, description, term, log_index, 1 if success else 0),
            )
            ev_id = int(cur.lastrowid)
        return {
            "id": ev_id,
            "node_id": self.node_id,
            "timestamp": timestamp,
            "category": category,
            "description": description,
            "term": term,
            "index": log_index,
            "success": success,
        }

    def get_events(self, limit: int = 100) -> List[Dict[str, Any]]:
        with self._tx() as conn:
            rows = conn.execute(
                "SELECT * FROM node_events ORDER BY id DESC LIMIT ?", (limit,)
            ).fetchall()
        return [
            {
                "id": r["id"],
                "node_id": self.node_id,
                "timestamp": r["timestamp"],
                "category": r["category"],
                "description": r["description"],
                "term": r["term"],
                "index": r["log_index"],
                "success": bool(r["success"]),
            }
            for r in rows
        ]
