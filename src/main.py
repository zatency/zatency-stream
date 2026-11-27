import time
import uuid

from fastapi import Depends, FastAPI, Request, Response
from prometheus_client import CONTENT_TYPE_LATEST, Counter, generate_latest

from .auth import verify_stream_auth
from .config import settings
from .models import CdcBatchRequest, DeadLetterRecord, StreamBatchResponse
from .pipeline import ZeroCopyCdcPipeline

app = FastAPI(
    title="Zatency Stream",
    version=settings.version,
    description="Zero-copy real-time CDC & event streaming pipeline for enterprise AI vector sync.",
)

pipeline = ZeroCopyCdcPipeline()

EVENTS_COMMITTED = Counter(
    "zatency_stream_events_committed_total", "Total CDC events committed downstream"
)
EVENTS_DLQ = Counter(
    "zatency_stream_events_dlq_total", "Total CDC events routed to dead-letter queue"
)


@app.middleware("http")
async def tracing_and_security_headers(request: Request, call_next):
    req_id = request.headers.get("X-Request-ID") or f"zs-{uuid.uuid4().hex[:12]}"
    t0 = time.perf_counter()
    response: Response = await call_next(request)
    elapsed_ms = round((time.perf_counter() - t0) * 1000, 2)
    response.headers["X-Request-ID"] = req_id
    response.headers["X-Response-Time-Ms"] = str(elapsed_ms)
    response.headers["X-Content-Type-Options"] = "nosniff"
    response.headers["Cache-Control"] = "no-store"
    return response


@app.get("/health")
async def health() -> dict:
    return {
        "status": "ok",
        "service": settings.app_name,
        "version": settings.version,
        "sink_mode": "zatency_graph_http" if pipeline.is_live_sink else "local_sandbox",
    }


@app.get("/ready")
async def readiness() -> dict:
    return {"status": "ready", "chunk_max_chars": settings.chunk_max_chars}


@app.get("/metrics")
async def metrics() -> Response:
    return Response(content=generate_latest(), media_type=CONTENT_TYPE_LATEST)


@app.post(
    "/v1/cdc/events",
    response_model=StreamBatchResponse,
    dependencies=[Depends(verify_stream_auth)],
)
async def ingest_cdc_batch(
    payload: CdcBatchRequest, request: Request
) -> StreamBatchResponse:
    req_id = request.headers.get("X-Request-ID") or f"zs-{uuid.uuid4().hex[:12]}"
    res = await pipeline.process_batch(payload.events, request_id=req_id)
    EVENTS_COMMITTED.inc(res.events_committed)
    EVENTS_DLQ.inc(res.events_routed_to_dlq)
    return res


@app.get(
    "/v1/dlq/{tenant_id}",
    response_model=list[DeadLetterRecord],
    dependencies=[Depends(verify_stream_auth)],
)
async def list_dead_letters(tenant_id: str) -> list[DeadLetterRecord]:
    return pipeline.get_dlq(tenant_id)
