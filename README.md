# AI Copilot Telemetry & Reinforcement Learning Data Platform — Azure

## Architecture Overview

```
┌────────────────────────────────────────────────────────────────────────────┐
│                        Azure Kubernetes Service (AKS)                      │
│                                                                            │
│  ┌─────────────────┐     ┌──────────────────┐     ┌────────────────────┐  │
│  │ Telemetry       │────▶│  Azure EventHubs  │────▶│ Databricks         │  │
│  │ Producer Pods   │     │  (10M+ events/day)│     │ Structured         │  │
│  │ (user signals)  │     │                  │     │ Streaming           │  │
│  └─────────────────┘     └──────────────────┘     └────────┬───────────┘  │
│                                                             │              │
│  ┌──────────────────────────────────────────────────────────▼───────────┐  │
│  │                    ADLS Gen2 — Medallion Lakehouse                   │  │
│  │   Bronze (raw events) → Silver (cleaned signals) → Gold (features)   │  │
│  └──────────────┬──────────────────────┬────────────────────────────────┘  │
│                 │                      │                                   │
│  ┌──────────────▼──────┐  ┌────────────▼────────────┐                     │
│  │  Feature Store      │  │  Vector Database         │                     │
│  │  (Feast + Redis)    │  │  (pgvector — embeddings) │                     │
│  └──────────────┬──────┘  └────────────┬────────────┘                     │
│                 │                      │                                   │
│  ┌──────────────▼──────────────────────▼────────────────────────────────┐  │
│  │            RL Feedback Loop — Reward Signal Aggregator                │  │
│  │        (model evaluation → RLHF data → retraining triggers)          │  │
│  └───────────────────────────────────────────────────────────────────────┘  │
│                                                                            │
│  ┌────────────────────────────────────────────────────────────────────┐    │
│  │  OpenTelemetry Collector → Data Mesh Anomaly Detector → Alerting   │    │
│  └────────────────────────────────────────────────────────────────────┘    │
└────────────────────────────────────────────────────────────────────────────┘
```

## Stack

| Layer | Technology |
|---|---|
| Ingestion | Azure EventHubs, Python SDK |
| Streaming | Databricks Structured Streaming, Delta Live Tables |
| Lakehouse | ADLS Gen2, Delta Lake (Bronze/Silver/Gold) |
| Feature Store | Feast + Redis online store |
| Vector DB | PostgreSQL + pgvector |
| Observability | OpenTelemetry, Prometheus, Grafana |
| IaC | Bicep (Azure) |
| Orchestration | AKS (Kubernetes) |
| RL Feedback | Custom reward signal pipeline |

## Project Structure

```
copilot-telemetry-rl-platform/
├── infra/                    # Bicep IaC — all Azure resources
│   ├── main.bicep
│   ├── modules/              # EventHubs, Databricks, AKS, Storage
│   └── parameters/           # dev / prod parameter files
├── ingestion/                # EventHubs telemetry producer & consumer
│   ├── producer/             # Simulates + emits Copilot user signals
│   └── consumer/             # Reads from EventHubs, checkpoints to ADLS
├── streaming/                # Databricks Structured Streaming jobs
│   ├── notebooks/            # Bronze → Silver → Gold Databricks notebooks
│   └── jobs/                 # Job config JSON for Databricks REST API
├── feature_store/            # Feast feature definitions + serving
│   ├── feature_repo/         # feature_store.yaml, entities, features
│   └── serving/              # Online feature retrieval server
├── vector_db/                # pgvector embeddings pipeline
│   ├── embeddings/           # Embedding generation + similarity search
│   └── schema/               # SQL init — pgvector schema
├── observability/            # OpenTelemetry + anomaly detection
│   ├── otel/                 # Tracer, metrics, exporter setup
│   └── anomaly/              # Data mesh anomaly detector + alerting
├── rl_feedback/              # RL reward signal + model evaluation
├── k8s/                      # Kubernetes manifests
│   ├── deployments/
│   ├── services/
│   └── configmaps/
└── tests/                    # Unit tests for all components
```

## Quick Start

### 1. Provision Azure Infrastructure
```bash
cd infra
az deployment group create \
  --resource-group rg-copilot-telemetry \
  --template-file main.bicep \
  --parameters @parameters/dev.parameters.json
```

### 2. Deploy to AKS
```bash
kubectl apply -f k8s/namespace.yaml
kubectl apply -f k8s/configmaps/
kubectl apply -f k8s/deployments/
kubectl apply -f k8s/services/
```

### 3. Start Telemetry Ingestion
```bash
cd ingestion/producer
pip install -r ../../requirements.txt
python telemetry_producer.py
```

### 4. Run Databricks Streaming Jobs
```bash
databricks jobs run-now --job-id $(cat streaming/jobs/streaming_job_config.json | jq .job_id)
```

### 5. Bootstrap Feature Store
```bash
cd feature_store/feature_repo
feast apply
feast materialize-incremental $(date -u +"%Y-%m-%dT%H:%M:%S")
```

## Environment Variables

```bash
# Azure
AZURE_EVENTHUB_CONNECTION_STRING=
AZURE_EVENTHUB_NAME=copilot-telemetry
AZURE_STORAGE_ACCOUNT=
AZURE_STORAGE_KEY=
ADLS_CONTAINER=telemetry-lakehouse

# Databricks
DATABRICKS_HOST=
DATABRICKS_TOKEN=

# Feature Store
FEAST_REDIS_HOST=
FEAST_REDIS_PORT=6379

# Vector DB
PGVECTOR_HOST=
PGVECTOR_PORT=5432
PGVECTOR_DB=copilot_vectors
PGVECTOR_USER=
PGVECTOR_PASSWORD=

# Observability
OTEL_EXPORTER_OTLP_ENDPOINT=http://otel-collector:4317
PROMETHEUS_PUSH_GATEWAY=http://prometheus-pushgateway:9091
```
