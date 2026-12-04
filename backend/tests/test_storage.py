"""Tests for durable per-node WAL, atomic snapshots, log compaction, and corruption detection."""

from __future__ import annotations

from pathlib import Path

import pytest

from app.node_storage import DurableNodeStorage, StorageCorruptionError


def test_wal_persistence_snapshot_compaction_and_recovery(tmp_path: Path):
    storage = DurableNodeStorage("node-a", tmp_path)
    storage.save_meta(
        current_term=2,
        voted_for="node-a",
        commit_index=0,
        last_applied=0,
        snapshot_index=0,
        snapshot_term=0,
    )

    for idx in range(1, 6):
        storage.append_log_entry(
            {
                "index": idx,
                "term": 2,
                "command_type": "CREATE",
                "key": f"k{idx}",
                "value": f"v{idx}",
                "version": 1,
                "idempotency_key": f"idem-{idx}",
                "is_demo": False,
                "timestamp": "2026-12-04T10:00:00+00:00",
            }
        )

    kv = {
        f"k{i}": {
            "key": f"k{i}",
            "value": f"v{i}",
            "version": 1,
            "commit_index": i,
            "term": 2,
            "updated_at": "2026-12-04T10:00:00+00:00",
            "updated_by_node": "node-a",
            "is_demo": False,
        }
        for i in range(1, 6)
    }
    storage.save_kv_and_applied(kv, commit_index=5, last_applied=5)

    # Create snapshot at index 3 and compact log entries <= 3
    snap = storage.save_snapshot_and_compact(
        last_included_index=3,
        last_included_term=2,
        kv_state={k: kv[k] for k in ("k1", "k2", "k3")},
        idempotency_cache={},
        current_term=2,
        voted_for="node-a",
        commit_index=5,
        last_applied=5,
    )
    assert snap["payload"]["last_included_index"] == 3

    # Reload from fresh DurableNodeStorage instance
    reloaded = DurableNodeStorage("node-a", tmp_path)
    state = reloaded.load_state()
    assert state["meta"]["current_term"] == 2
    assert state["meta"]["voted_for"] == "node-a"
    assert state["meta"]["snapshot_index"] == 3
    assert [e["index"] for e in state["log"]] == [4, 5]
    assert len(state["kv_state"]) == 5


def test_corruption_detection_in_wal_and_snapshot(tmp_path: Path):
    storage = DurableNodeStorage("node-a", tmp_path)
    storage.save_meta(1, "node-a", 0, 0, 0, 0)
    storage.append_log_entry(
        {
            "index": 1,
            "term": 1,
            "command_type": "CREATE",
            "key": "secure.k",
            "value": "ok",
            "version": 1,
            "idempotency_key": None,
            "is_demo": False,
            "timestamp": "2026-12-04T10:00:00+00:00",
        }
    )

    # Tamper with WAL file
    original = storage.wal_path.read_text(encoding="utf-8")
    storage.wal_path.write_text(original.replace("secure.k", "tamper.k"), encoding="utf-8")

    with pytest.raises(StorageCorruptionError, match="checksum mismatch"):
        storage.load_state()

    # Restore valid WAL and test snapshot corruption
    storage.wal_path.write_text(original, encoding="utf-8")
    storage.save_snapshot_and_compact(1, 1, {}, {}, 1, "node-a", 1, 1)
    snap_raw = storage.snapshot_path.read_text(encoding="utf-8")
    storage.snapshot_path.write_text(snap_raw.replace('"last_included_term":1', '"last_included_term":99'), encoding="utf-8")

    with pytest.raises(StorageCorruptionError, match="Snapshot checksum mismatch"):
        storage.load_state()
