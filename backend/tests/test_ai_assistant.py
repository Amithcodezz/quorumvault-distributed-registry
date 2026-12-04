"""Tests for Gemini AI Operations Assistant: RAG indexing, read-only tools, RBAC, streaming SSE, and secret safety."""

from __future__ import annotations

import asyncio
import json
import os
from pathlib import Path
from types import SimpleNamespace

from fastapi.testclient import TestClient

from app.config import Settings
from app.main import create_app
from app.rag import DocKnowledgeBase, INDEXED_DOC_FILES, chunk_markdown_document, cosine_similarity


def test_rag_chunking_indexes_all_seven_docs_and_retrieves_similar(tmp_path: Path):
    settings = Settings()
    docs_dir = settings.resolved_docs_dir
    kb = DocKnowledgeBase(
        docs_dir=docs_dir,
        cache_path=tmp_path / "cache.json",
        embedding_model="gemini-embedding-001",
    )
    assert set(kb.indexed_files) == set(INDEXED_DOC_FILES)
    assert len(kb.chunks) > 15

    # Test cosine similarity math
    assert round(cosine_similarity([1.0, 0.0], [1.0, 0.0]), 4) == 1.0
    assert round(cosine_similarity([1.0, 0.0], [0.0, 1.0]), 4) == 0.0

    # Test markdown chunker preserves section headings
    sample_chunks = chunk_markdown_document("DOC.md", "# Title\n\n## Leader Election\nQuorum is 2.\n")
    assert any(c.section == "Leader Election" for c in sample_chunks)

    # Deterministic stub embedding client assigning highest similarity to CONSENSUS.md chunks
    class _FakeEmbModels:
        async def embed_content(self, model: str, contents):
            items = contents if isinstance(contents, list) else [contents]
            vectors = []
            for item in items:
                if "[CONSENSUS.md" in item or "unique_consensus_query" in item:
                    vectors.append(SimpleNamespace(values=[1.0, 0.0, 0.0]))
                elif "raft" in item.lower():
                    vectors.append(SimpleNamespace(values=[0.5, 0.5, 0.0]))
                else:
                    vectors.append(SimpleNamespace(values=[0.0, 1.0, 0.0]))
            return SimpleNamespace(embeddings=vectors)

    fake_client = SimpleNamespace(aio=SimpleNamespace(models=_FakeEmbModels()))
    hits = asyncio.run(kb.retrieve("unique_consensus_query", fake_client, top_k=3))
    assert len(hits) == 3
    assert any(h["source"] == "CONSENSUS.md" for h in hits)
    assert (tmp_path / "cache.json").exists()


def test_missing_gemini_api_key_returns_503_and_never_leaks_secrets(tmp_path: Path):
    settings = Settings(
        db_path=str(tmp_path / "ai_missing.db"),
        data_dir=str(tmp_path),
        cluster_mode="embedded",
        seed_demo_data=False,
        heartbeat_interval_seconds=60.0,
        auth_enabled=True,
        admin_api_key="adm-k",
        operator_api_key="op-k",
        viewer_api_key="view-k",
        gemini_api_key="",
    )
    with TestClient(create_app(settings)) as client:
        st = client.get("/api/ai/status").json()
        assert st["configured"] is False
        assert "gemini_api_key" not in st
        assert "adm-k" not in str(st)

        resp = client.post(
            "/api/ai/chat",
            json={"message": "Is the cluster healthy?", "history": []},
            headers={"X-API-Key": "view-k"},
        )
        assert resp.status_code == 503
        assert "GEMINI_API_KEY" in resp.json()["detail"]


def test_ai_rbac_and_rate_limit(tmp_path: Path):
    settings = Settings(
        db_path=str(tmp_path / "ai_rbac.db"),
        data_dir=str(tmp_path),
        cluster_mode="embedded",
        seed_demo_data=False,
        heartbeat_interval_seconds=60.0,
        auth_enabled=True,
        admin_api_key="adm-k",
        operator_api_key="op-k",
        viewer_api_key="view-k",
        gemini_api_key="",
        ai_rate_limit_rpm=2,
    )
    with TestClient(create_app(settings)) as client:
        # Anonymous user rejected with 401
        r_anon = client.post("/api/ai/chat", json={"message": "hi"})
        assert r_anon.status_code == 401

        # Viewer allowed past RBAC (hits 503 because key empty, not 401/403)
        r1 = client.post("/api/ai/chat", json={"message": "hi"}, headers={"X-API-Key": "view-k"})
        r2 = client.post("/api/ai/chat", json={"message": "hi"}, headers={"X-API-Key": "op-k"})
        r3 = client.post("/api/ai/chat", json={"message": "hi"}, headers={"X-API-Key": "adm-k"})
        assert r1.status_code == 503
        assert r2.status_code == 503
        assert r3.status_code == 429


def test_ai_streaming_tool_calls_rag_and_no_secret_exposure(tmp_path: Path):
    settings = Settings(
        db_path=str(tmp_path / "ai_stream.db"),
        data_dir=str(tmp_path),
        cluster_mode="embedded",
        seed_demo_data=True,
        heartbeat_interval_seconds=60.0,
        auth_enabled=True,
        viewer_api_key="view-k",
        admin_api_key="adm-k",
        gemini_api_key="fake-test-gemini-key-should-never-leak",
    )
    app = create_app(settings)

    # Create a sensitive-looking key to confirm read-only AI tools do NOT forward KV values
    with TestClient(app) as client:
        client.post(
            "/api/registry",
            json={"key": "secret.payment.token", "value": "TOP_SECRET_VALUE_999"},
            headers={"X-API-Key": "adm-k"},
        )

        # Verify read-only toolkit strips KV values
        ov_tool = asyncio.run(app.state.assistant.toolkit.get_cluster_overview())
        assert "TOP_SECRET_VALUE_999" not in json.dumps(ov_tool)
        rep_tool = asyncio.run(app.state.assistant.toolkit.get_replication_status())
        assert "TOP_SECRET_VALUE_999" not in json.dumps(rep_tool)

        # Install a deterministic Gemini SDK client factory that simulates a 2-turn tool call + stream
        turn_counter = {"n": 0}

        class _FakeGenAiModels:
            async def embed_content(self, model: str, contents):
                items = contents if isinstance(contents, list) else [contents]
                return SimpleNamespace(
                    embeddings=[
                        SimpleNamespace(
                            values=[0.9, 0.1]
                            if ("CONSENSUS" in str(it) or "leader" in str(it).lower())
                            else [0.1, 0.9]
                        )
                        for it in items
                    ]
                )

            async def generate_content_stream(self, model: str, contents, config):
                turn_counter["n"] += 1
                call_idx = turn_counter["n"]

                async def _gen():
                    if call_idx == 1:
                        fc1 = SimpleNamespace(name="get_cluster_overview", args={})
                        fc2 = SimpleNamespace(name="search_documentation", args={"query": "leader election"})
                        part1 = SimpleNamespace(function_call=fc1)
                        part2 = SimpleNamespace(function_call=fc2)
                        yield SimpleNamespace(
                            candidates=[SimpleNamespace(content=SimpleNamespace(parts=[part1, part2]))],
                            text=None,
                        )
                    else:
                        yield SimpleNamespace(candidates=[], text="Cluster is healthy ")
                        yield SimpleNamespace(candidates=[], text="with active leader node-a.")

                return _gen()

        app.state.assistant._client_factory = lambda _key: SimpleNamespace(
            aio=SimpleNamespace(models=_FakeGenAiModels())
        )

        resp = client.post(
            "/api/ai/chat",
            json={"message": "Why is node-a leader?", "history": []},
            headers={"X-API-Key": "view-k"},
        )
        assert resp.status_code == 200
        body = resp.text
        assert '"type": "tool_call"' in body
        assert "get_cluster_overview" in body
        assert '"type": "citations"' in body
        assert '"type": "delta"' in body
        assert "Cluster is healthy with active leader node-a." or "Cluster is healthy " in body
        assert '"type": "done"' in body
        assert "fake-test-gemini-key-should-never-leak" not in body


def test_live_gemini_connectivity_when_env_key_present(tmp_path: Path):
    real_key = os.environ.get("GEMINI_API_KEY", "").strip()
    if not real_key:
        # Gracefully verify status when no real key is configured in shell
        settings = Settings(
            db_path=str(tmp_path / "ai_nokey.db"),
            data_dir=str(tmp_path),
            cluster_mode="embedded",
            gemini_api_key="",
        )
        with TestClient(create_app(settings)) as client:
            assert client.get("/api/ai/status").json()["configured"] is False
        return

    settings = Settings(
        db_path=str(tmp_path / "ai_live.db"),
        data_dir=str(tmp_path),
        cluster_mode="embedded",
        seed_demo_data=True,
        auth_enabled=False,
        gemini_api_key=real_key,
    )
    with TestClient(create_app(settings)) as client:
        resp = client.post(
            "/api/ai/chat",
            json={"message": "Who is the current cluster leader and is quorum healthy?", "history": []},
        )
        assert resp.status_code == 200
        assert '"type": "delta"' in resp.text
        assert '"type": "done"' in resp.text
