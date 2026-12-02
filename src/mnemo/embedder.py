"""Local ONNX embedding provider (FastEmbed BAAI/bge-small-en-v1.5) + deterministic test embedder."""

from __future__ import annotations

import hashlib
import math
import re
from typing import Protocol

from .config import DEFAULT_EMBED_DIM, DEFAULT_EMBED_MODEL

_WORD_RE = re.compile(r"[a-z0-9_]+")


class Embedder(Protocol):
    model_name: str
    dim: int

    def embed_documents(self, texts: list[str]) -> list[list[float]]: ...
    def embed_query(self, text: str) -> list[float]: ...


def _l2_normalize(vec: list[float]) -> list[float]:
    norm = math.sqrt(sum(v * v for v in vec))
    if norm <= 1e-12:
        return vec
    return [v / norm for v in vec]


class FastEmbedder:
    """Lazy-loaded CPU ONNX embedder backed by FastEmbed (`BAAI/bge-small-en-v1.5`)."""

    def __init__(self, model_name: str = DEFAULT_EMBED_MODEL, dim: int = DEFAULT_EMBED_DIM) -> None:
        self.model_name = model_name
        self.dim = dim
        self._model = None

    def _ensure_model(self):
        if self._model is None:
            from fastembed import TextEmbedding

            self._model = TextEmbedding(model_name=self.model_name)
        return self._model

    def embed_documents(self, texts: list[str]) -> list[list[float]]:
        if not texts:
            return []
        model = self._ensure_model()
        if hasattr(model, "passage_embed"):
            raw = model.passage_embed(texts)
        else:
            raw = model.embed(texts)
        return [_l2_normalize([float(x) for x in vec]) for vec in raw]

    def embed_query(self, text: str) -> list[float]:
        model = self._ensure_model()
        if hasattr(model, "query_embed"):
            vec = next(iter(model.query_embed([text])))
        else:
            vec = next(iter(model.embed([text])))
        return _l2_normalize([float(x) for x in vec])


class DeterministicHashEmbedder:
    """Zero-network feature-hashing embedder for instant offline unit tests."""

    def __init__(self, dim: int = DEFAULT_EMBED_DIM) -> None:
        self.model_name = f"deterministic-hash-{dim}"
        self.dim = dim

    def _encode_one(self, text: str) -> list[float]:
        vec = [0.0] * self.dim
        tokens = _WORD_RE.findall(text.lower())
        features = list(tokens)
        # Add character 4-grams so morphological variants ('running' / 'runner') share cosine similarity
        for tok in tokens:
            if len(tok) >= 4:
                features.extend(tok[i : i + 4] for i in range(len(tok) - 3))
        for feat in features:
            h = hashlib.blake2b(feat.encode("utf-8"), digest_size=8).digest()
            idx = int.from_bytes(h[:4], "little") % self.dim
            sign = 1.0 if (h[4] & 1) == 0 else -1.0
            vec[idx] += sign
        return _l2_normalize(vec)

    def embed_documents(self, texts: list[str]) -> list[list[float]]:
        return [self._encode_one(t) for t in texts]

    def embed_query(self, text: str) -> list[float]:
        return self._encode_one(text)
