# ─────────────────────────────────────────────────────────────────────────────
# app/services/embedding.py
#
# Wraps the sentence-transformers library to produce fixed-size numerical
# vectors (embeddings) from complaint description text.
#
# WHY EMBEDDINGS?
# ───────────────
# Plain keyword matching ("pothole" == "pothole") misses paraphrases like
# "big hole in road" and "road damage near intersection".  A sentence-
# transformer maps any text to a 384-dimensional vector where semantically
# similar texts are geometrically close (high cosine similarity), regardless
# of exact wording.  This enables fuzzy duplicate detection.
#
# MODEL: all-MiniLM-L6-v2
#   - 80 MB download, 384-dim output
#   - ~15 ms inference on CPU (fast enough for synchronous requests)
#   - Good quality/size tradeoff for short civic complaint text
#
# THREADING NOTE
# ──────────────
# model.encode() is a synchronous, CPU-bound call.  Calling it directly in
# an async route handler would block the asyncio event loop, preventing ALL
# other requests from being processed for ~15 ms.  We offload it to the
# default thread-pool executor so asyncio can continue serving other requests
# while the CPU is busy computing the embedding.
# ─────────────────────────────────────────────────────────────────────────────

import asyncio
import time
from typing import Optional

import structlog
from sentence_transformers import SentenceTransformer

logger = structlog.get_logger()

# Module-level singleton: the model is loaded once at startup and reused for
# every request.  Loading is expensive (~3-5 s); inference is cheap (~15 ms).
_model: Optional[SentenceTransformer] = None


def load_model(model_name: str) -> None:
    # Called during FastAPI lifespan startup (main.py).
    # SentenceTransformer() downloads the model from HuggingFace Hub on the
    # first call (cached locally afterwards), then loads weights into RAM.
    global _model
    logger.info("embedding_model_loading", model=model_name)
    t0 = time.perf_counter()
    _model = SentenceTransformer(model_name)
    elapsed_ms = round((time.perf_counter() - t0) * 1000)
    logger.info(
        "embedding_model_ready",
        model=model_name,
        load_ms=elapsed_ms,
        vector_dim=_model.get_sentence_embedding_dimension(),
    )


def get_model() -> SentenceTransformer:
    # Guard that prevents encode_text() from silently returning garbage if
    # called before load_model() — e.g. in a test that skips lifespan startup.
    if _model is None:
        raise RuntimeError("Embedding model not loaded — call load_model() during startup.")
    return _model


async def encode_text(text: str) -> list[float]:
    # Offload synchronous CPU inference to the thread-pool executor.
    # asyncio.get_running_loop() returns the currently running event loop —
    # this is the correct way to access the loop from an async context.
    # run_in_executor(None, fn) uses the default ThreadPoolExecutor.
    #
    # convert_to_numpy=True avoids a PyTorch → numpy conversion step inside
    # the library; we call .tolist() ourselves to get a plain Python list.
    model = get_model()
    t0 = time.perf_counter()
    loop = asyncio.get_running_loop()
    vector = await loop.run_in_executor(None, lambda: model.encode(text, convert_to_numpy=True))
    elapsed_ms = round((time.perf_counter() - t0) * 1000)
    result = vector.tolist()
    logger.debug("embedding_encoded", text_chars=len(text), encode_ms=elapsed_ms, dims=len(result))
    return result


def format_vector(vec: list[float]) -> str:
    # asyncpg cannot serialise a Python list[float] to PostgreSQL's VECTOR type
    # automatically.  We format it as the literal string "[f1,f2,...,fn]" and
    # pass it with a ::vector cast in the SQL, which pgvector understands.
    return "[" + ",".join(str(x) for x in vec) + "]"
