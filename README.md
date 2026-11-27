# zatency-stream — Zero-Copy Real-Time CDC & Event Streaming Pipeline

**Asynchronous Database Mutation Capture via MongoDB Change Streams, Debezium CDC, and Apache Kafka—Enforcing Data Contracts, Dead-Letter Queue (DLQ) Isolation, Instant `ACL_SYNC` Propagation, and Sub-Second Vector Index Synchronization.**

[![Zatency Platform](https://img.shields.io/badge/Zatency-Platform_v4.2-0F172A?style=flat-square&logo=googlechrome&logoColor=white)](https://zatency.com)
[![Port](https://img.shields.io/badge/Default_Port-8083-2563EB?style=flat-square&logo=fastapi&logoColor=white)](#api-reference)
[![License](https://img.shields.io/badge/License-Apache_2.0-22C55E?style=flat-square&logo=apache&logoColor=white)](https://www.apache.org/licenses/LICENSE-2.0)
[![CDC Pipeline](https://img.shields.io/badge/CDC-MongoDB_Streams_and_Kafka-00ED64?style=flat-square&logo=mongodb&logoColor=white)](#execution-lifecycle--architecture)
[![Python](https://img.shields.io/badge/Python-3.11_plus-3776AB?style=flat-square&logo=python&logoColor=white)](#quickstart)

---

## Sections
- [Overview](#overview)
- [Execution Lifecycle & Architecture](#execution-lifecycle--architecture)
- [Core Capabilities](#core-capabilities)
- [CDC Latency & Reliability Benchmarks](#cdc-latency--reliability-benchmarks)
- [Quickstart](#quickstart)
- [API Reference](#api-reference)
- [Configuration](#configuration)
- [Security & Observability](#security--observability)
- [Open-Core vs. Enterprise Edition](#open-core-vs-enterprise-edition)
- [Ecosystem Integration](#ecosystem-integration)

---

## Overview

**`zatency-stream`** is the zero-copy Change Data Capture (CDC) and real-time event streaming pipeline of the **[Zatency Platform](https://github.com/zatency)**. Scheduled nightly batch ETL jobs fail in regulated enterprise AI because agents reason over stale records, revoked employee permissions persist in vector indexes, and malformed upstream rows silently corrupt embeddings.

Engineered for **single-tenant private VPCs (AWS, Microsoft Azure, Google Cloud)** and **physically air-gapped clusters**, `zatency-stream` captures `INSERT`, `UPDATE`, `DELETE`, and `ACL_SYNC` mutations asynchronously from **MongoDB Change Streams**, **Debezium**, and **Apache Kafka**, validates every payload against collection schema contracts, routes malformed rows to a tenant-isolated Dead-Letter Queue (`/v1/dlq`), and synchronizes **[`zatency-graph`](https://github.com/zatency/zatency-graph)** (`:8081`) in milliseconds.

---

## Execution Lifecycle & Architecture

`zatency-stream` runs on default port **`:8083`**, capturing database and permission mutations and dispatching incremental chunk upserts, deletes, and RBAC updates downstream to `zatency-graph` (`:8081`):

```mermaid
sequenceDiagram
    autonumber
    participant Source as MongoDB Streams / Debezium / Kafka
    participant Stream as zatency-stream (:8083)
    participant DLQ as Dead-Letter Queue (/v1/dlq)
    participant Graph as zatency-graph (:8081)

    Source->>+Stream: POST /v1/cdc/events (INSERT | UPDATE | DELETE | ACL_SYNC, resume_token)
    Stream->>Stream: Constant-time auth (zsk-...) & collection schema contract check
    alt Schema Drift or Malformed Payload
        Stream->>DLQ: Isolate event + validation error metadata (/v1/dlq/{tenant_id})
        Stream-->>Source: 202 Accepted (Routed to DLQ; checkpoint advanced)
    else Contract Validated
        alt Operation == ACL_SYNC
            Stream->>+Graph: POST /v1/ingest (Update allowed_roles without re-embedding)
            Graph-->>-Stream: 202 Accepted (RBAC metadata synced)
        else Operation == DELETE
            Stream->>+Graph: DELETE /v1/documents (Purge tenant_id + doc_id)
            Graph-->>-Stream: 200 OK (Chunks & graph edges purged)
        else Operation == INSERT or UPDATE
            Stream->>Stream: Deterministic semantic chunking & entity extraction
            Stream->>+Graph: POST /v1/ingest (Upsert chunks, ACLs & graph edges)
            Graph-->>-Stream: 202 Accepted (Vector & property graph updated)
        end
        Stream->>Stream: Commit monotonic resume_token cursor per (tenant_id, collection)
        Stream-->>-Source: 200 OK (Committed offset + sync receipt)
    end
```

---

## Core Capabilities

- **Zero-Staleness Vector Synchronization:** Processes `INSERT`, `UPDATE`, and `DELETE` CDC mutations in milliseconds so enterprise AI agents never retrieve stale or deleted records.
- **Instant Permission (`ACL_SYNC`) Propagation:** Updates document-level `allowed_roles` immediately when upstream database or IdP permissions change—without re-computing dense embeddings.
- **Schema Drift Guardrails & DLQ:** Validates incoming records against strict collection data contracts and isolates malformed payloads in `/v1/dlq/{tenant_id}` instead of corrupting downstream vector indexes.
- **Checkpoint Resume Tokens:** Tracks monotonic `resume_token` / LSN cursors per `(tenant_id, collection)` to guarantee idempotent, exactly-once recovery after worker restarts.
- **Zero-Config Local Sandbox:** Boots immediately out-of-the-box in `local_sandbox` mode with deterministic chunking and in-memory DLQ inspection—zero external Kafka or MongoDB brokers required for local CI/CD.

---

## CDC Latency & Reliability Benchmarks

| Pipeline Stage | Execution Mechanism | Typical Latency | Operational & Governance Guarantee |
| :--- | :--- | :---: | :--- |
| **Data Contract Validation** | Strict JSON Schema & tenant check | **< 0.4 ms** | Malformed rows isolated in `/v1/dlq/{tenant_id}` |
| **Permission Sync (`ACL_SYNC`)** | Metadata-only RBAC patch to `zatency-graph` | **< 8 ms** | Immediate access revocation without re-embedding |
| **Full Mutation Sync (`INSERT`/`UPDATE`)** | Deterministic chunking + `/v1/ingest` | **< 25 ms** | Near-zero staleness between OLTP DB and Graph RAG |
| **Crash Recovery & Replay** | Monotonic `(tenant_id, collection)` cursor | **Idempotent** | Zero lost mutations across pod restarts |

---

## Quickstart

### Option 1: Run with Docker (Recommended)

```bash
git clone https://github.com/zatency/zatency-stream.git
cd zatency-stream

docker build -t zatency-stream .

# 1. Local Sandbox Mode (zero external dependencies)
docker run -p 8083:8083 zatency-stream

# 2. Connected Runtime Mode (Syncing live to zatency-graph)
docker run -p 8083:8083 \
  -e ZATENCY_GRAPH_URL="http://zatency-graph:8081" \
  -e STREAM_GATEWAY_KEY="zstk-your-secret-gateway-key" \
  zatency-stream
```

### Option 2: Run from Source

```bash
git clone https://github.com/zatency/zatency-stream.git
cd zatency-stream

python -m venv .venv && source .venv/bin/activate
pip install -e ".[dev]"

ruff check src tests
python -m pytest -v

uvicorn src.main:app --host 0.0.0.0 --port 8083
```

---

## API Reference

All `/v1/*` endpoints support constant-time Bearer token authentication (`Authorization: Bearer zstk-...`) when `STREAM_GATEWAY_KEY` is configured and expose Prometheus telemetry at `GET /metrics`.

| Method | Endpoint | Description |
| :--- | :--- | :--- |
| `POST` | `/v1/cdc/events` | Ingests a batch of `INSERT`, `UPDATE`, `DELETE`, or `ACL_SYNC` CDC mutations with `resume_token` cursor tracking. |
| `GET` | `/v1/dlq/{tenant_id}` | Inspects malformed or schema-violating events quarantined in a tenant's Dead-Letter Queue. |
| `GET` | `/v1/checkpoints/{tenant_id}` | Retrieves committed monotonic `resume_token` / LSN cursors per collection. |
| `GET` | `/health` | Service liveness probe and active sink mode (`zatency_graph_http` vs. `local_sandbox`). |
| `GET` | `/ready` | Readiness probe and active chunking/contract configuration. |
| `GET` | `/metrics` | Prometheus OpenMetrics endpoint (`zatency_stream_events_committed_total`, `zatency_stream_events_dlq_total`). |

### 1. Publish CDC Mutation Events (`POST /v1/cdc/events`)

```bash
curl -X POST http://localhost:8083/v1/cdc/events \
  -H "Content-Type: application/json" \
  -d '{
    "tenant_id": "acme-corp",
    "collection": "compliance_policies",
    "events": [
      {
        "event_id": "evt-2026-9910",
        "op": "UPSERT",
        "resume_token": "8265F1A0000000012B022C0100296E5A",
        "doc_id": "POL-2026-04",
        "allowed_roles": ["compliance", "admin"],
        "source_title": "EU AI Act & SOC 2 Data Governance Policy",
        "text": "All high-risk inference workloads must log immutable WORM audit traces."
      }
    ]
  }'
```

### 2. Inspect Tenant Dead-Letter Queue (`GET /v1/dlq/{tenant_id}`)

```bash
curl -X GET http://localhost:8083/v1/dlq/acme-corp
```

---

## Configuration

| Environment Variable | Default | Description |
| :--- | :--- | :--- |
| `BIND_HOST` | `0.0.0.0` | Network interface bind address. |
| `BIND_PORT` | `8083` | HTTP server listen port. |
| `ZATENCY_GRAPH_URL` | *(empty — Sandbox Mode)* | Target `zatency-graph` base URL (e.g., `http://localhost:8081`) for live vector/graph syncing. |
| `GRAPH_GATEWAY_KEY` | *(empty)* | Bearer token (`zgk-...`) used when authenticating downstream requests to `zatency-graph`. |
| `STREAM_GATEWAY_KEY` | *(empty — open local mode)* | Constant-time Bearer token (`zstk-...`) enforced on `/v1/*` endpoints. |
| `CHUNK_SIZE_CHARS` | `1200` | Maximum character window for deterministic document chunking. |
| `CHUNK_OVERLAP_CHARS` | `150` | Character overlap preserved across adjacent semantic chunks. |

---

## Security & Observability

- **Container & Transport Hardening:** Runs as a non-root container user (`zatency`), enforces constant-time API key comparison (`hmac.compare_digest`), and injects `X-Content-Type-Options: nosniff` and `Cache-Control: no-store` on all responses.
- **Health & Readiness Probes:** Exposes `GET /health` (liveness and active sink mode: `zatency_graph_http` vs. `local_sandbox`) and `GET /ready` (readiness and chunking configuration) for Kubernetes (`EKS` / `AKS` / `GKE`).
- **Prometheus Telemetry:** Exposes `GET /metrics` (`zatency_stream_events_committed_total`, `zatency_stream_events_dlq_total`) for real-time CDC throughput and schema-drift alerting.

---

## Open-Core vs. Enterprise Edition

| Capability | Community Edition (Apache 2.0) | Zatency Stream Enterprise |
| :--- | :---: | :---: |
| Real-time `INSERT`, `UPDATE`, `DELETE` & `ACL_SYNC` processor | ✅ | ✅ |
| Collection schema contract validation & Dead-Letter Queue | ✅ | ✅ |
| Direct HTTP sink connector for `zatency-graph` | ✅ | ✅ |
| Managed Debezium + Apache Kafka + Apache Flink operator | Roadmap | ✅ |
| Native MongoDB Change Streams daemon with persistent cursor store | — | ✅ |
| Multimodal PDF / OCR layout-aware streaming ingestion workers | — | ✅ |
| Immutable SOC 2 / HIPAA data-lineage & replay ledger | — | ✅ |

> **Enterprise Deployment:** Evaluating high-throughput Kafka/Flink streaming, native Change Streams daemons, or enterprise SLAs? [Schedule an Architecture Session](https://zatency.com/contact) or review the [System Architecture Blueprint](https://zatency.com/architecture).

---

## Ecosystem Integration

- **Permission-Aware Vector & Graph Sink:** Dispatches incremental chunk upserts, deletes, and `ACL_SYNC` permission updates directly into **[`zatency-graph`](https://github.com/zatency/zatency-graph)** (`:8081`).
- **Cache Invalidation Trigger:** Pairs with **[`zatency-cache`](https://github.com/zatency/zatency-cache)** (`:8084`) to purge stale cached answers whenever underlying source records or access roles mutate.
- **Tamper-Evident Lineage Receipts:** Streams CDC commit and DLQ quarantine events to **[`zatency-ledger`](https://github.com/zatency/zatency-ledger)** (`:8085`) for **SOC 2 Type II, HIPAA, and GDPR** data-lineage audits.

---

## License

Licensed under the [Apache License 2.0](https://www.apache.org/licenses/LICENSE-2.0).
