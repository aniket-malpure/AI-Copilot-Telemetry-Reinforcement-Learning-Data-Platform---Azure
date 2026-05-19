"""
embedding_pipeline.py — Generates and stores sentence-transformer embeddings
for Copilot responses in the pgvector database.

Runs as a Kubernetes CronJob every hour, processing Gold-layer Delta records
that don't yet have embeddings. Enables:
  - Semantic similarity search for RL training data curation
  - Response quality clustering by embedding space geometry
  - Duplicate detection in training datasets
"""

from __future__ import annotations

import asyncio
import hashlib
import logging
import os
from dataclasses import dataclass
from typing import List, Optional, Tuple

import asyncpg
import numpy as np
from sentence_transformers import SentenceTransformer

logger = logging.getLogger(__name__)


@dataclass
class ResponseRecord:
    event_id: str
    session_id: str
    model_variant: str
    prompt_category: Optional[str]
    response_text: str
    reward_score: Optional[float]
    user_rating: Optional[int]
    event_date: str


class EmbeddingPipeline:
    """
    Batch embedding pipeline.

    Reads new Gold-layer session records from the telemetry Delta table,
    generates 768-dimensional embeddings using all-mpnet-base-v2,
    and upserts them into pgvector for similarity search.

    Designed for ~500K embeddings/hour on 4-core AKS pods.
    """

    EMBEDDING_MODEL = "sentence-transformers/all-mpnet-base-v2"
    BATCH_SIZE = 256          # Optimal for GPU memory on Standard_D4s_v3
    MAX_TEXT_LENGTH = 512     # Truncation limit for transformer

    def __init__(
        self,
        pg_dsn: str,
        gold_delta_path: str,
        batch_size: int = BATCH_SIZE,
    ):
        self.pg_dsn = pg_dsn
        self.gold_delta_path = gold_delta_path
        self.batch_size = batch_size
        self._model: Optional[SentenceTransformer] = None
        self._pool: Optional[asyncpg.Pool] = None

    def _get_model(self) -> SentenceTransformer:
        if self._model is None:
            logger.info(f"Loading embedding model: {self.EMBEDDING_MODEL}")
            self._model = SentenceTransformer(self.EMBEDDING_MODEL)
        return self._model

    async def _get_pool(self) -> asyncpg.Pool:
        if self._pool is None:
            self._pool = await asyncpg.create_pool(self.pg_dsn, min_size=2, max_size=10)
        return self._pool

    def _truncate_text(self, text: str) -> str:
        """Truncate to MAX_TEXT_LENGTH tokens (approximate by chars)."""
        return text[: self.MAX_TEXT_LENGTH * 4]  # ~4 chars per token avg

    def _generate_embeddings(self, texts: List[str]) -> np.ndarray:
        """
        Batch embed texts using sentence-transformers.
        Returns float32 array of shape (N, 768).
        """
        model = self._get_model()
        truncated = [self._truncate_text(t) for t in texts]
        embeddings = model.encode(
            truncated,
            batch_size=self.batch_size,
            show_progress_bar=False,
            normalize_embeddings=True,    # Cosine similarity-optimized
            convert_to_numpy=True,
        )
        return embeddings.astype(np.float32)

    async def _fetch_unembedded_records(
        self, pool: asyncpg.Pool, limit: int = 10_000
    ) -> List[ResponseRecord]:
        """
        Fetch Gold-layer records not yet present in response_embeddings.
        Uses LEFT JOIN anti-pattern for efficient set difference.
        """
        async with pool.acquire() as conn:
            rows = await conn.fetch(
                """
                SELECT
                    g.event_id, g.session_id, g.model_variant,
                    g.prompt_category, g.response_text,
                    g.reward_score, g.user_rating, g.event_date::TEXT
                FROM gold_session_features g
                LEFT JOIN response_embeddings e ON e.event_id = g.event_id::UUID
                WHERE e.id IS NULL
                  AND g.response_text IS NOT NULL
                  AND LENGTH(g.response_text) > 20
                ORDER BY g.event_date DESC
                LIMIT $1
                """,
                limit,
            )
        return [
            ResponseRecord(
                event_id=r["event_id"],
                session_id=r["session_id"],
                model_variant=r["model_variant"],
                prompt_category=r["prompt_category"],
                response_text=r["response_text"],
                reward_score=r["reward_score"],
                user_rating=r["user_rating"],
                event_date=r["event_date"],
            )
            for r in rows
        ]

    async def _upsert_embeddings(
        self,
        pool: asyncpg.Pool,
        records: List[ResponseRecord],
        embeddings: np.ndarray,
    ) -> int:
        """Bulk upsert embeddings to pgvector table."""
        async with pool.acquire() as conn:
            await conn.executemany(
                """
                INSERT INTO response_embeddings
                    (event_id, session_id, model_variant, prompt_category,
                     embedding, response_text, reward_score, user_rating, event_date)
                VALUES ($1::UUID, $2, $3, $4, $5, $6, $7, $8, $9::DATE)
                ON CONFLICT (event_id) DO UPDATE
                    SET embedding    = EXCLUDED.embedding,
                        reward_score = EXCLUDED.reward_score
                """,
                [
                    (
                        rec.event_id,
                        rec.session_id,
                        rec.model_variant,
                        rec.prompt_category,
                        embeddings[i].tolist(),   # asyncpg converts list → vector
                        rec.response_text[:1000],  # Store truncated for context
                        rec.reward_score,
                        rec.user_rating,
                        rec.event_date,
                    )
                    for i, rec in enumerate(records)
                ],
            )
        return len(records)

    async def _sync_high_quality_cache(self, pool: asyncpg.Pool) -> None:
        """
        Refresh the high_quality_responses table with recent high-reward embeddings.
        This table is used as positive examples for RL training.
        """
        async with pool.acquire() as conn:
            await conn.execute(
                """
                INSERT INTO high_quality_responses
                    (session_id, event_id, embedding, response_text, reward_score,
                     model_variant, prompt_category)
                SELECT
                    session_id, event_id, embedding, response_text, reward_score,
                    model_variant, prompt_category
                FROM response_embeddings
                WHERE reward_score >= 0.8
                  AND created_at > NOW() - INTERVAL '1 hour'
                ON CONFLICT DO NOTHING
                """
            )
        logger.info("High-quality response cache synced.")

    async def run(self) -> None:
        """
        Main pipeline loop. Processes all unembedded records in batches.
        """
        pool = await self._get_pool()
        total_processed = 0

        while True:
            records = await self._fetch_unembedded_records(pool, limit=self.batch_size * 4)
            if not records:
                logger.info(f"No new records to embed. Total this run: {total_processed}")
                break

            # Process in batches to stay within GPU memory
            for i in range(0, len(records), self.batch_size):
                batch = records[i : i + self.batch_size]
                texts = [r.response_text for r in batch]

                embeddings = await asyncio.get_event_loop().run_in_executor(
                    None, self._generate_embeddings, texts
                )

                count = await self._upsert_embeddings(pool, batch, embeddings)
                total_processed += count
                logger.info(f"Embedded and stored {count} records (running total: {total_processed})")

        await self._sync_high_quality_cache(pool)
        await pool.close()


async def main():
    logging.basicConfig(level=os.getenv("LOG_LEVEL", "INFO"))
    pipeline = EmbeddingPipeline(
        pg_dsn=(
            f"postgresql://{os.environ['PGVECTOR_USER']}:{os.environ['PGVECTOR_PASSWORD']}"
            f"@{os.environ['PGVECTOR_HOST']}:{os.getenv('PGVECTOR_PORT', '5432')}"
            f"/{os.getenv('PGVECTOR_DB', 'copilot_vectors')}"
        ),
        gold_delta_path=os.environ["GOLD_DELTA_PATH"],
    )
    await pipeline.run()


if __name__ == "__main__":
    asyncio.run(main())
