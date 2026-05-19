-- vector_db/schema/init.sql
-- Initialize pgvector schema for Copilot response embeddings.
-- Enables semantic similarity search across Copilot outputs
-- for RL training data curation and response quality clustering.

-- Enable pgvector extension (Azure PostgreSQL Flexible Server)
CREATE EXTENSION IF NOT EXISTS vector;
CREATE EXTENSION IF NOT EXISTS pg_trgm;   -- For fuzzy text search alongside vector search

-- ──────────────────────────────────────────────────────────────
-- Response embeddings table
-- Stores sentence-transformer embeddings of Copilot responses
-- ──────────────────────────────────────────────────────────────
CREATE TABLE IF NOT EXISTS response_embeddings (
    id              BIGSERIAL PRIMARY KEY,
    event_id        UUID NOT NULL,                -- FK to telemetry_events
    session_id      TEXT NOT NULL,
    model_variant   TEXT NOT NULL,
    prompt_category TEXT,
    embedding       VECTOR(768),                  -- all-mpnet-base-v2 dimensions
    response_text   TEXT,                         -- Truncated for context (no PII)
    reward_score    FLOAT,                        -- From Gold feature store
    user_rating     SMALLINT,
    created_at      TIMESTAMPTZ DEFAULT NOW(),
    event_date      DATE NOT NULL
);

-- IVFFlat index for approximate nearest-neighbor search
-- lists=100 is optimal for ~1M rows (sqrt(n) rule)
CREATE INDEX IF NOT EXISTS idx_response_embeddings_ivfflat
    ON response_embeddings
    USING ivfflat (embedding vector_cosine_ops)
    WITH (lists = 100);

-- B-tree indexes for filtering before vector search
CREATE INDEX IF NOT EXISTS idx_response_embeddings_model_variant
    ON response_embeddings (model_variant, event_date);
CREATE INDEX IF NOT EXISTS idx_response_embeddings_session
    ON response_embeddings (session_id);
CREATE INDEX IF NOT EXISTS idx_response_embeddings_reward
    ON response_embeddings (reward_score DESC)
    WHERE reward_score IS NOT NULL;

-- ──────────────────────────────────────────────────────────────
-- Prompt embeddings table
-- Enables semantic deduplication of training data
-- ──────────────────────────────────────────────────────────────
CREATE TABLE IF NOT EXISTS prompt_clusters (
    cluster_id      BIGSERIAL PRIMARY KEY,
    centroid        VECTOR(768) NOT NULL,
    cluster_label   TEXT,                         -- Human-readable semantic label
    category        TEXT,
    member_count    INT DEFAULT 0,
    avg_reward      FLOAT,
    created_at      TIMESTAMPTZ DEFAULT NOW(),
    updated_at      TIMESTAMPTZ DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_prompt_clusters_centroid
    ON prompt_clusters
    USING ivfflat (centroid vector_cosine_ops)
    WITH (lists = 50);

-- ──────────────────────────────────────────────────────────────
-- High-quality response cache
-- Pre-computed "gold" responses for RL positive examples
-- ──────────────────────────────────────────────────────────────
CREATE TABLE IF NOT EXISTS high_quality_responses (
    id              BIGSERIAL PRIMARY KEY,
    session_id      TEXT NOT NULL,
    event_id        UUID NOT NULL,
    embedding       VECTOR(768),
    response_text   TEXT NOT NULL,
    reward_score    FLOAT NOT NULL CHECK (reward_score >= 0.8),  -- Only high-reward
    model_variant   TEXT NOT NULL,
    prompt_category TEXT,
    created_at      TIMESTAMPTZ DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_hq_responses_embedding
    ON high_quality_responses
    USING ivfflat (embedding vector_cosine_ops)
    WITH (lists = 50);

-- ──────────────────────────────────────────────────────────────
-- Similarity search helper function
-- ──────────────────────────────────────────────────────────────
CREATE OR REPLACE FUNCTION find_similar_responses(
    query_embedding VECTOR(768),
    top_k           INT DEFAULT 10,
    min_reward      FLOAT DEFAULT 0.5,
    filter_variant  TEXT DEFAULT NULL
)
RETURNS TABLE (
    event_id        UUID,
    session_id      TEXT,
    model_variant   TEXT,
    reward_score    FLOAT,
    similarity      FLOAT,
    response_text   TEXT
)
LANGUAGE SQL STABLE AS $$
    SELECT
        event_id,
        session_id,
        model_variant,
        reward_score,
        1 - (embedding <=> query_embedding) AS similarity,
        response_text
    FROM response_embeddings
    WHERE
        reward_score >= min_reward
        AND (filter_variant IS NULL OR model_variant = filter_variant)
        AND embedding IS NOT NULL
    ORDER BY embedding <=> query_embedding
    LIMIT top_k;
$$;

-- ──────────────────────────────────────────────────────────────
-- Table partitioning for query performance at scale
-- ──────────────────────────────────────────────────────────────
-- Partition response_embeddings by month for efficient time-range queries
-- (Run this after initial data load; requires pg_partman in prod)

-- Scheduled materialized view: top clusters updated daily
CREATE MATERIALIZED VIEW IF NOT EXISTS top_reward_clusters AS
    SELECT
        pc.cluster_id,
        pc.cluster_label,
        pc.category,
        pc.member_count,
        pc.avg_reward,
        COUNT(hqr.id) AS high_quality_member_count
    FROM prompt_clusters pc
    LEFT JOIN high_quality_responses hqr
        ON 1 - (pc.centroid <=> hqr.embedding) > 0.85   -- Within cluster radius
    GROUP BY pc.cluster_id, pc.cluster_label, pc.category, pc.member_count, pc.avg_reward
    ORDER BY pc.avg_reward DESC;

CREATE UNIQUE INDEX IF NOT EXISTS idx_top_reward_clusters_id
    ON top_reward_clusters (cluster_id);
