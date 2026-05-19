"""
config.py — Configuration for telemetry producer.
Reads from environment variables with safe defaults for local dev.
"""

import os
from dataclasses import dataclass


@dataclass(frozen=True)
class ProducerConfig:
    # Azure EventHubs
    eventhub_connection_string: str
    telemetry_hub_name: str
    feedback_hub_name: str
    anomaly_hub_name: str

    # Throughput tuning
    batch_size: int           # Max events per send batch
    send_interval_ms: int     # How often to flush the batch
    max_retries: int

    # Simulation (dev/test only)
    simulate_users: int       # Number of concurrent simulated sessions
    events_per_second: int    # Target throughput for load testing

    # Observability
    otel_endpoint: str
    log_level: str


def load_config() -> ProducerConfig:
    return ProducerConfig(
        eventhub_connection_string=os.environ["AZURE_EVENTHUB_CONNECTION_STRING"],
        telemetry_hub_name=os.getenv("AZURE_EVENTHUB_NAME", "copilot-telemetry"),
        feedback_hub_name=os.getenv("AZURE_FEEDBACK_HUB_NAME", "copilot-feedback"),
        anomaly_hub_name=os.getenv("AZURE_ANOMALY_HUB_NAME", "pipeline-anomalies"),

        batch_size=int(os.getenv("PRODUCER_BATCH_SIZE", "500")),
        send_interval_ms=int(os.getenv("PRODUCER_SEND_INTERVAL_MS", "1000")),
        max_retries=int(os.getenv("PRODUCER_MAX_RETRIES", "3")),

        simulate_users=int(os.getenv("SIMULATE_USERS", "100")),
        events_per_second=int(os.getenv("EVENTS_PER_SECOND", "1000")),

        otel_endpoint=os.getenv("OTEL_EXPORTER_OTLP_ENDPOINT", "http://otel-collector:4317"),
        log_level=os.getenv("LOG_LEVEL", "INFO"),
    )
