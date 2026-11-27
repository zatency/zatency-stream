# Zatency Stream

**Zero-Copy Real-Time CDC & Event Streaming Pipeline for Enterprise AI.**

Captures row-level database mutations and access-control changes asynchronously via **MongoDB Change Streams**, **Debezium CDC**, and **Apache Kafka**—enforcing schema contracts, routing malformed payloads to a Dead-Letter Queue (DLQ), and synchronizing vector indexes in milliseconds.

[![License](https://img.shields.io/badge/License-Apache_2.0-blue.svg)](LICENSE)
[![Python 3.11+](https://img.shields.io/badge/Python-3.11%2B-3776AB?logo=python&logoColor=white)](https://python.org)
[![MongoDB Change Streams](https://img.shields.io/badge/MongoDB-Change%20Streams-00ED64?logo=mongodb&logoColor=white)](https://mongodb.com)
[![Zatency](https://img.shields.io/badge/Engineered%20by-Zatency-0f172a.svg)](https://zatency.com)


---

## Architecture Overview

```text
                       ┌──────────────────────────────────────┐
                       │  MongoDB Change Streams / Debezium   │
                       │  (INSERT | UPDATE | DELETE | ACL)    │
                       └──────────────────┬───────────────────┘
                                          │ POST /v1/cdc/events
                                          ▼
┌─────────────────────────────────────────────────────────────────────────────────┐
│                         Zatency Stream Zero-Copy Runtime                        │
│                                                                                 │
│  1. Data Contract Validator    ──► Blocks schema drift; routes bad rows to DLQ  │
│  2. Real-Time ACL Propagator   ──► Syncs role mutations without re-embedding    │
│  3. Deterministic Chunker      ──► Slices mutated documents + tracks checkpoints│
│  4. Vector & Graph Sink        ──► Dispatches incremental upserts/deletes       │
└─────────────────────────────────────────┬───────────────────────────────────────┘
                                          │
                                          ▼
                       ┌──────────────────────────────────────┐
                       │  Zatency Graph / MongoDB Atlas       │
                       │  (Zero-Staleness Vector Index)       │
                       └──────────────────────────────────────┘
```

### Core Capabilities
* **Zero-Staleness Vector Synchronization:** Processes `INSERT`, `UPDATE`, and `DELETE` CDC events in milliseconds so AI agents never reason over stale or deleted records.
* **Instant Permission (`ACL_SYNC`) Propagation:** Updates document-level `allowed_roles` immediately when upstream database permissions change.
* **Schema Drift Guardrails & DLQ:** Validates incoming records against collection contracts and isolates malformed events in `/v1/dlq/{tenant_id}` instead of corrupting downstream vector stores.
* **Checkpoint Resume Tokens:** Tracks monotonic `resume_token` / LSN cursors per `(tenant_id, collection)` for exactly-once recovery.

---

## Quickstart (30 Seconds)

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

## Observability Endpoints
* **`GET /health`** — Service liveness probe and active sink mode (`zatency_graph_http` vs. `local_sandbox`).
* **`GET /ready`** — Readiness probe and chunking configuration.
* **`GET /metrics`** — Prometheus metrics (`zatency_stream_events_committed_total`, `zatency_stream_events_dlq_total`).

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

Need high-throughput Kafka/Flink streaming, native Change Streams daemons, or enterprise SLAs?  
👉 **[Schedule an Architecture Session at zatency.com](https://zatency.com/contact)**

## License
Licensed under the [Apache License 2.0](LICENSE).
