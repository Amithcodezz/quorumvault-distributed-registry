"""Markdown documentation chunking, Gemini embeddings, and cosine similarity RAG retrieval."""

from __future__ import annotations

import hashlib
import json
import math
import re
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Dict, List, Optional


INDEXED_DOC_FILES: List[str] = [
    "README.md",
    "ARCHITECTURE.md",
    "CONSENSUS.md",
    "SECURITY.md",
    "DEPLOYMENT.md",
    "FAILURE_SCENARIOS.md",
    "API_CONTRACT.md",
]


@dataclass
class DocChunk:
    chunk_id: str
    source: str
    section: str
    text: str
    content_hash: str


def _sha256(text: str) -> str:
    return hashlib.sha256(text.encode("utf-8")).hexdigest()


def cosine_similarity(vec_a: List[float], vec_b: List[float]) -> float:
    """Compute cosine similarity between two embedding vectors safely."""
    if not vec_a or not vec_b or len(vec_a) != len(vec_b):
        return 0.0
    dot = sum(a * b for a, b in zip(vec_a, vec_b))
    norm_a = math.sqrt(sum(a * a for a in vec_a))
    norm_b = math.sqrt(sum(b * b for b in vec_b))
    if norm_a == 0.0 or norm_b == 0.0:
        return 0.0
    return dot / (norm_a * norm_b)


def chunk_markdown_document(
    doc_name: str,
    content: str,
    max_chars: int = 900,
    overlap_chars: int = 120,
) -> List[DocChunk]:
    """Split a markdown file by section headings into bounded overlapping chunks."""
    lines = content.splitlines()
    sections: List[tuple[str, List[str]]] = []
    current_section = "Overview"
    current_lines: List[str] = []

    heading_re = re.compile(r"^(#{1,3})\s+(.+)$")
    for line in lines:
        m = heading_re.match(line.strip())
        if m:
            if current_lines and any(l.strip() for l in current_lines):
                sections.append((current_section, current_lines))
            current_section = m.group(2).strip()
            current_lines = [line]
        else:
            current_lines.append(line)

    if current_lines and any(l.strip() for l in current_lines):
        sections.append((current_section, current_lines))

    chunks: List[DocChunk] = []
    seq = 0
    for sec_title, sec_lines in sections:
        block = "\n".join(sec_lines).strip()
        if not block:
            continue
        if len(block) <= max_chars:
            seq += 1
            chunks.append(
                DocChunk(
                    chunk_id=f"{doc_name}#{seq}",
                    source=doc_name,
                    section=sec_title,
                    text=block,
                    content_hash=_sha256(f"{doc_name}:{sec_title}:{block}"),
                )
            )
            continue

        # Sub-split oversized sections cleanly by character window with line/paragraph awareness
        start = 0
        while start < len(block):
            end = min(len(block), start + max_chars)
            if end < len(block):
                split_nl = block.rfind("\n", start + max_chars // 2, end)
                if split_nl > start:
                    end = split_nl
            piece = block[start:end].strip()
            if piece:
                seq += 1
                chunks.append(
                    DocChunk(
                        chunk_id=f"{doc_name}#{seq}",
                        source=doc_name,
                        section=sec_title,
                        text=piece,
                        content_hash=_sha256(f"{doc_name}:{sec_title}:{piece}"),
                    )
                )
            if end >= len(block):
                break
            start = max(start + 1, end - overlap_chars)

    return chunks


class DocKnowledgeBase:
    """Indexes QuorumVault documentation chunks and retrieves relevant context via Gemini embeddings."""

    def __init__(self, docs_dir: Path, cache_path: Path, embedding_model: str) -> None:
        self.docs_dir = docs_dir
        self.cache_path = cache_path
        self.embedding_model = embedding_model
        self.chunks: List[DocChunk] = []
        self.indexed_files: List[str] = []
        self._embeddings: Dict[str, List[float]] = {}
        self._load_docs()
        self._load_cache()

    def _load_docs(self) -> None:
        self.chunks = []
        self.indexed_files = []
        for fname in INDEXED_DOC_FILES:
            fpath = self.docs_dir / fname
            if not fpath.exists():
                continue
            text = fpath.read_text(encoding="utf-8")
            self.indexed_files.append(fname)
            self.chunks.extend(chunk_markdown_document(fname, text))

    def _load_cache(self) -> None:
        if not self.cache_path.exists():
            return
        try:
            raw = json.loads(self.cache_path.read_text(encoding="utf-8"))
            if raw.get("model") == self.embedding_model and isinstance(raw.get("vectors"), dict):
                self._embeddings = raw["vectors"]
        except Exception:
            self._embeddings = {}

    def _save_cache(self) -> None:
        try:
            self.cache_path.parent.mkdir(parents=True, exist_ok=True)
            payload = {"model": self.embedding_model, "vectors": self._embeddings}
            self.cache_path.write_text(json.dumps(payload), encoding="utf-8")
        except Exception:
            pass

    async def ensure_embeddings(self, genai_client: Any) -> None:
        """Compute Gemini embeddings for any chunks missing from the cache."""
        missing = [c for c in self.chunks if c.content_hash not in self._embeddings]
        if not missing:
            return

        # Batch embed up to 20 chunks per request for speed and quota efficiency
        batch_size = 20
        for i in range(0, len(missing), batch_size):
            batch = missing[i : i + batch_size]
            result = await genai_client.aio.models.embed_content(
                model=self.embedding_model,
                contents=[f"[{c.source} - {c.section}]\n{c.text}" for c in batch],
            )
            for chunk, emb in zip(batch, result.embeddings):
                self._embeddings[chunk.content_hash] = list(emb.values)

        self._save_cache()

    async def retrieve(
        self,
        query: str,
        genai_client: Any,
        top_k: int = 4,
    ) -> List[Dict[str, Any]]:
        """Embed query using Gemini and return top-k documentation chunks by cosine similarity."""
        if not self.chunks:
            return []

        await self.ensure_embeddings(genai_client)
        q_res = await genai_client.aio.models.embed_content(
            model=self.embedding_model,
            contents=query,
        )
        q_vec = list(q_res.embeddings[0].values)

        scored: List[tuple[float, DocChunk]] = []
        for chunk in self.chunks:
            vec = self._embeddings.get(chunk.content_hash)
            if not vec:
                continue
            sim = cosine_similarity(q_vec, vec)
            scored.append((sim, chunk))

        scored.sort(key=lambda item: item[0], reverse=True)
        top = scored[:top_k]
        return [
            {
                "chunk_id": chunk.chunk_id,
                "source": chunk.source,
                "section": chunk.section,
                "score": round(score, 4),
                "text": chunk.text,
            }
            for score, chunk in top
        ]
