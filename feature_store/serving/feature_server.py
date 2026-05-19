"""
feature_server.py — FastAPI feature serving endpoint.

Wraps Feast online store (Redis) for low-latency feature retrieval
during Copilot model inference. Deployed as a Kubernetes service
on AKS with horizontal pod autoscaling.

Target SLA: p99 < 5ms feature retrieval latency.
"""

from __future__ import annotations

import logging
import os
from contextlib import asynccontextmanager
from typing import Dict, List, Optional

import uvicorn
from fastapi import FastAPI, HTTPException, Request
from feast import FeatureStore
from opentelemetry.instrumentation.fastapi import FastAPIInstrumentor
from pydantic import BaseModel

logger = logging.getLogger(__name__)


# ──────────────────────────────────────────────────────────────
# Feast store initialization
# ──────────────────────────────────────────────────────────────
_store: Optional[FeatureStore] = None


def get_store() -> FeatureStore:
    global _store
    if _store is None:
        repo_path = os.getenv("FEAST_REPO_PATH", "/app/feature_repo")
        _store = FeatureStore(repo_path=repo_path)
    return _store


@asynccontextmanager
async def lifespan(app: FastAPI):
    logger.info("Warming up Feast feature store connection...")
    get_store()
    logger.info("Feature store ready.")
    yield
    logger.info("Feature server shutting down.")


app = FastAPI(
    title="Copilot Feature Server",
    description="Online feature retrieval for Copilot model inference",
    version="1.0.0",
    lifespan=lifespan,
)
FastAPIInstrumentor.instrument_app(app)


# ──────────────────────────────────────────────────────────────
# Request / Response models
# ──────────────────────────────────────────────────────────────

class FeatureRequest(BaseModel):
    session_ids: List[str]
    feature_names: List[str] = [
        "session_quality_features:reward_score",
        "session_quality_features:positive_rate",
        "session_quality_features:negative_rate",
        "session_engagement_features:avg_latency_ms",
        "session_engagement_features:prompt_count",
    ]


class FeatureResponse(BaseModel):
    features: Dict[str, Dict[str, Optional[float]]]  # session_id → feature_name → value
    missing_session_ids: List[str]


class HealthResponse(BaseModel):
    status: str
    store_initialized: bool


# ──────────────────────────────────────────────────────────────
# Endpoints
# ──────────────────────────────────────────────────────────────

@app.get("/health", response_model=HealthResponse)
async def health():
    return HealthResponse(status="ok", store_initialized=_store is not None)


@app.post("/features/get-online", response_model=FeatureResponse)
async def get_online_features(request: FeatureRequest):
    """
    Retrieve online features for a batch of session IDs.

    Used by the Copilot inference service to fetch behavioral features
    for real-time model variant routing and personalization.
    """
    if not request.session_ids:
        raise HTTPException(status_code=400, detail="session_ids must not be empty")
    if len(request.session_ids) > 500:
        raise HTTPException(status_code=400, detail="Max 500 session_ids per request")

    store = get_store()
    try:
        feature_vector = store.get_online_features(
            features=request.feature_names,
            entity_rows=[{"session_id": sid} for sid in request.session_ids],
        ).to_dict()
    except Exception as exc:
        logger.error(f"Feast retrieval error: {exc}")
        raise HTTPException(status_code=503, detail=f"Feature store unavailable: {exc}")

    # Restructure from column-oriented to row-oriented (per session_id)
    result: Dict[str, Dict] = {}
    missing: List[str] = []
    session_ids = feature_vector.get("session_id", [])

    for i, sid in enumerate(session_ids):
        row = {}
        has_data = False
        for feat in request.feature_names:
            feat_key = feat.split(":")[-1]   # "session_quality_features:reward_score" → "reward_score"
            val = feature_vector.get(feat_key, [None] * len(session_ids))[i]
            row[feat_key] = val
            if val is not None:
                has_data = True
        if has_data:
            result[sid] = row
        else:
            missing.append(sid)

    return FeatureResponse(features=result, missing_session_ids=missing)


@app.post("/features/get-historical")
async def get_historical_features(
    session_ids: List[str],
    start_date: str,
    end_date: str,
):
    """
    Retrieve historical features for RL training dataset generation.
    Returns a JSON-serializable dict suitable for pandas DataFrame construction.
    """
    import pandas as pd

    entity_df = pd.DataFrame(
        {"session_id": session_ids, "event_timestamp": pd.to_datetime(end_date)}
    )

    store = get_store()
    try:
        training_df = store.get_historical_features(
            entity_df=entity_df,
            features=[
                "session_quality_features:reward_score",
                "session_quality_features:positive_rate",
                "session_quality_features:thumbs_up_count",
                "session_quality_features:thumbs_down_count",
                "session_engagement_features:avg_latency_ms",
                "session_engagement_features:prompt_count",
                "session_engagement_features:session_duration_sec",
            ],
        ).to_df()
    except Exception as exc:
        raise HTTPException(status_code=503, detail=str(exc))

    return training_df.fillna(0).to_dict(orient="records")


if __name__ == "__main__":
    uvicorn.run(
        "feature_server:app",
        host="0.0.0.0",
        port=int(os.getenv("PORT", "8080")),
        workers=int(os.getenv("WORKERS", "4")),
        log_level="info",
    )
