"""
schemas.py — Telemetry event schema definitions using Pydantic.

All Copilot user interaction signals are typed here before being emitted
to Azure EventHubs. Strong typing ensures downstream Delta Lake schema
consistency without manual DDL management.
"""

from __future__ import annotations

import uuid
from datetime import datetime
from enum import Enum
from typing import Any, Dict, List, Optional

from pydantic import BaseModel, Field, validator


class SignalType(str, Enum):
    """Category of user interaction signal captured from Copilot."""
    PROMPT_SUBMITTED = "prompt_submitted"
    RESPONSE_RECEIVED = "response_received"
    THUMBS_UP = "thumbs_up"
    THUMBS_DOWN = "thumbs_down"
    CORRECTION_MADE = "correction_made"
    COPY_ACTION = "copy_action"
    REGENERATE_REQUEST = "regenerate_request"
    SESSION_START = "session_start"
    SESSION_END = "session_end"
    FEATURE_USED = "feature_used"


class ModelVariant(str, Enum):
    """Copilot model variant that served the response."""
    CONTROL = "control"
    VARIANT_A = "variant_a"
    VARIANT_B = "variant_b"
    EXPERIMENT = "experiment"


class PromptCategory(str, Enum):
    """High-level category of the user prompt (for RL reward bucketing)."""
    CODE_GENERATION = "code_generation"
    CODE_EXPLANATION = "code_explanation"
    DEBUGGING = "debugging"
    DOCUMENTATION = "documentation"
    SUMMARIZATION = "summarization"
    QUESTION_ANSWERING = "question_answering"
    CREATIVE = "creative"
    UNKNOWN = "unknown"


class TelemetryEvent(BaseModel):
    """
    Core telemetry event schema.
    Emitted by every Copilot user interaction and sent to EventHubs.
    """
    event_id: str = Field(default_factory=lambda: str(uuid.uuid4()))
    session_id: str = Field(..., description="User session identifier")
    user_id_hash: str = Field(..., description="SHA-256 hashed user ID — no PII stored")
    tenant_id: str = Field(..., description="Organization tenant identifier")
    signal_type: SignalType
    timestamp_utc: datetime = Field(default_factory=datetime.utcnow)
    model_variant: ModelVariant = ModelVariant.CONTROL
    prompt_category: Optional[PromptCategory] = None

    # Interaction metadata
    prompt_token_count: Optional[int] = Field(None, ge=0, le=32768)
    response_token_count: Optional[int] = Field(None, ge=0, le=32768)
    response_latency_ms: Optional[float] = Field(None, ge=0)
    context_window_pct_used: Optional[float] = Field(None, ge=0.0, le=1.0)

    # Quality signals (used as RL reward inputs)
    user_rating: Optional[int] = Field(None, ge=1, le=5)
    correction_edit_distance: Optional[int] = Field(None, ge=0)
    time_to_first_action_ms: Optional[float] = Field(None, ge=0)

    # Telemetry metadata
    client_platform: Optional[str] = None     # "vscode", "web", "teams"
    client_version: Optional[str] = None
    region: Optional[str] = None
    schema_version: str = "2.0"

    @validator("user_id_hash")
    def must_be_hashed(cls, v):
        if len(v) != 64:
            raise ValueError("user_id_hash must be a 64-char SHA-256 hex string")
        return v

    def to_eventhub_dict(self) -> Dict[str, Any]:
        """Serialize for EventHubs JSON body."""
        data = self.dict()
        data["timestamp_utc"] = self.timestamp_utc.isoformat()
        data["signal_type"] = self.signal_type.value
        data["model_variant"] = self.model_variant.value
        if self.prompt_category:
            data["prompt_category"] = self.prompt_category.value
        return data


class SessionSummary(BaseModel):
    """
    Aggregated session-level summary emitted at session end.
    Used as the primary RL reward signal unit.
    """
    session_id: str
    user_id_hash: str
    tenant_id: str
    model_variant: ModelVariant
    session_start_utc: datetime
    session_end_utc: datetime
    session_duration_sec: float

    total_prompts: int = Field(ge=0)
    total_tokens_consumed: int = Field(ge=0)
    avg_response_latency_ms: float = Field(ge=0)

    # RL reward components
    thumbs_up_count: int = Field(ge=0, default=0)
    thumbs_down_count: int = Field(ge=0, default=0)
    correction_count: int = Field(ge=0, default=0)
    copy_action_count: int = Field(ge=0, default=0)
    regenerate_count: int = Field(ge=0, default=0)

    # Computed reward signal (0.0 – 1.0)
    computed_reward_score: Optional[float] = Field(None, ge=0.0, le=1.0)

    prompt_category_distribution: Dict[str, int] = Field(default_factory=dict)
    schema_version: str = "2.0"

    def compute_reward(self) -> float:
        """
        Compute normalized reward score for RL training.

        Reward = weighted combination of:
          +0.4 for explicit thumbs-up
          -0.3 for thumbs-down
          -0.1 per correction (normalized)
          +0.2 for copy actions (implicit positive)
          -0.15 per regenerate (implicit negative)
        Clipped to [0.0, 1.0].
        """
        if self.total_prompts == 0:
            return 0.5  # Neutral for empty sessions

        positive = (
            (self.thumbs_up_count * 0.4)
            + (self.copy_action_count * 0.2)
        )
        negative = (
            (self.thumbs_down_count * 0.3)
            + (min(self.correction_count, 5) * 0.02)
            + (self.regenerate_count * 0.15)
        )
        raw = 0.5 + positive - negative
        self.computed_reward_score = max(0.0, min(1.0, raw))
        return self.computed_reward_score


class PipelineAnomalyEvent(BaseModel):
    """
    Data mesh anomaly event emitted by OpenTelemetry-instrumented pipelines.
    Sent to 'pipeline-anomalies' EventHub for downstream alerting.
    """
    anomaly_id: str = Field(default_factory=lambda: str(uuid.uuid4()))
    detected_at_utc: datetime = Field(default_factory=datetime.utcnow)
    pipeline_name: str
    stage: str                            # "bronze_ingestion", "silver_transform", etc.
    anomaly_type: str                     # "schema_drift", "null_spike", "late_data", etc.
    severity: str                         # "low", "medium", "high", "critical"
    affected_records: Optional[int] = None
    expected_value: Optional[str] = None
    observed_value: Optional[str] = None
    details: Dict[str, Any] = Field(default_factory=dict)
    auto_remediated: bool = False
    downstream_models_at_risk: List[str] = Field(default_factory=list)
