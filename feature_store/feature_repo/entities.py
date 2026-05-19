"""
entities.py — Feast entity definitions for Copilot telemetry platform.

Entities are the primary keys used to join features at serving time.
"""

from feast import Entity, ValueType

# Session entity — primary key for session-level features
session_entity = Entity(
    name="session_id",
    value_type=ValueType.STRING,
    description="Unique Copilot user session identifier",
    tags={"domain": "telemetry", "layer": "gold"},
)

# User entity — for cross-session user behavior features
user_entity = Entity(
    name="user_id_hash",
    value_type=ValueType.STRING,
    description="SHA-256 hashed user identifier (no PII stored)",
    tags={"domain": "telemetry", "pii": "false"},
)

# Tenant entity — for multi-tenant model tuning
tenant_entity = Entity(
    name="tenant_id",
    value_type=ValueType.STRING,
    description="Organization tenant identifier for model variant routing",
    tags={"domain": "telemetry"},
)
