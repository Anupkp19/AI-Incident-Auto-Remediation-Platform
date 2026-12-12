"""Embeddings for the vector memory (runbook index, past incidents).

`hash` is a deterministic, dependency-free feature-hashing embedder (works offline and in
the demo). `openai` uses text-embedding-3-small reduced to the same dimension, and falls
back to `hash` if the vendor call fails (e.g. 403), so the index never goes down.
"""

from __future__ import annotations

import hashlib
import math
import re

from .config import Settings
from .logging import get_logger

log = get_logger(__name__)
_TOKEN = re.compile(r"[a-z0-9_.\-]+")
_STOP = {"the", "a", "an", "and", "or", "of", "to", "in", "on", "for", "is", "are", "with", "at", "by", "be", "this", "that", "it", "as"}


def _tokens(text: str) -> list[str]:
    words = [w.strip(".-") for w in _TOKEN.findall(text.lower())]
    words = [w for w in words if w and w not in _STOP]
    return words + [f"{a}_{b}" for a, b in zip(words, words[1:], strict=False)]


def hash_embed(text: str, dim: int = 384) -> list[float]:
    vec = [0.0] * dim
    for tok in _tokens(text):
        h = int(hashlib.md5(tok.encode()).hexdigest(), 16)  # noqa: S324 - not security sensitive
        idx = h % dim
        vec[idx] += 1.0 if (h >> 8) & 1 else -1.0
    norm = math.sqrt(sum(v * v for v in vec)) or 1.0
    return [v / norm for v in vec]


class Embedder:
    def __init__(self, settings: Settings):
        self.settings = settings
        self._openai = None
        if settings.embedding_provider == "openai" and settings.openai_api_key:
            try:
                from langchain_openai import OpenAIEmbeddings

                self._openai = OpenAIEmbeddings(
                    model=settings.openai_embedding_model,
                    dimensions=settings.embedding_dim,
                    api_key=settings.openai_api_key,
                    max_retries=0,
                )
            except Exception as exc:  # noqa: BLE001
                log.warning("embeddings.openai_unavailable", error=str(exc))

    async def embed(self, text: str) -> list[float]:
        if self._openai is not None:
            try:
                return await self._openai.aembed_query(text)
            except Exception as exc:  # noqa: BLE001
                log.warning("embeddings.fallback_to_hash", error=str(exc))
        return hash_embed(text, self.settings.embedding_dim)
