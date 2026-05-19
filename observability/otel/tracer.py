"""
tracer.py — OpenTelemetry tracing setup for the Copilot telemetry platform.

Instruments all pipeline components with distributed tracing.
Exports to Azure Monitor (Application Insights) via OTLP exporter.
Traces span from EventHubs receipt → Bronze → Silver → Gold → Feature Store.
"""

import logging
import os

from opentelemetry import trace
from opentelemetry.exporter.otlp.proto.grpc.trace_exporter import OTLPSpanExporter
from opentelemetry.sdk.resources import Resource
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import BatchSpanProcessor, ConsoleSpanExporter
from opentelemetry.sdk.trace.sampling import TraceIdRatioBased

logger = logging.getLogger(__name__)


def setup_tracing(
    service_name: str = "copilot-telemetry-platform",
    service_version: str = "1.0.0",
    environment: str = None,
    sample_rate: float = 0.1,     # Sample 10% of traces in prod (cost control)
) -> trace.Tracer:
    """
    Initialize OpenTelemetry distributed tracing.

    In production, exports to OTLP endpoint (Azure Monitor / Grafana Tempo).
    In development (no OTEL_EXPORTER_OTLP_ENDPOINT set), falls back to console.

    Args:
        service_name: Identifies this service in Grafana/Azure Monitor
        sample_rate: Fraction of traces to export (0.1 = 10% sampling)
    """
    env = environment or os.getenv("ENVIRONMENT", "dev")

    resource = Resource.create({
        "service.name": service_name,
        "service.version": service_version,
        "deployment.environment": env,
        "cloud.provider": "azure",
        "cloud.platform": "azure_aks",
    })

    # Sampling: 100% in dev, configurable in prod
    sampler = TraceIdRatioBased(1.0 if env == "dev" else sample_rate)

    provider = TracerProvider(resource=resource, sampler=sampler)

    otlp_endpoint = os.getenv("OTEL_EXPORTER_OTLP_ENDPOINT")
    if otlp_endpoint:
        otlp_exporter = OTLPSpanExporter(endpoint=otlp_endpoint, insecure=True)
        provider.add_span_processor(BatchSpanProcessor(otlp_exporter))
        logger.info(f"OpenTelemetry: exporting traces to {otlp_endpoint}")
    else:
        # Dev fallback: print traces to stdout
        provider.add_span_processor(BatchSpanProcessor(ConsoleSpanExporter()))
        logger.info("OpenTelemetry: exporting traces to console (dev mode)")

    trace.set_tracer_provider(provider)
    return trace.get_tracer(service_name)
