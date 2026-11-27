from collections import defaultdict

import httpx

from .config import settings
from .contracts import ContractViolationError, DataContractValidator
from .models import (
    CdcEvent,
    CdcOperation,
    DeadLetterRecord,
    StreamBatchResponse,
)


def deterministic_chunk_text(text: str, max_chars: int = 800) -> list[str]:
    clean = text.strip()
    if not clean:
        return []
    if len(clean) <= max_chars:
        return [clean]

    chunks: list[str] = []
    start = 0
    while start < len(clean):
        end = min(start + max_chars, len(clean))
        chunks.append(clean[start:end].strip())
        start = end
    return [c for c in chunks if c]


class ZeroCopyCdcPipeline:
    """Processes real-time CDC streams with schema contracts, ACL sync & DLQ isolation."""

    def __init__(self) -> None:
        self.validator = DataContractValidator()
        # (tenant_id, doc_id) -> {"allowed_roles": list[str], "chunks": list[dict]}
        self._sandbox_index: dict[tuple[str, str], dict] = {}
        self._checkpoints: dict[str, str] = {}
        self._dlq: dict[str, list[DeadLetterRecord]] = defaultdict(list)

    @property
    def is_live_sink(self) -> bool:
        return bool(settings.graph_sink_url)

    async def process_batch(self, events: list[CdcEvent], request_id: str) -> StreamBatchResponse:
        committed = 0
        dlq_count = 0
        chunks_generated = 0
        latest_cp: str | None = None

        for ev in events:
            try:
                canonical_text = self.validator.validate(ev)
            except ContractViolationError as exc:
                dlq_count += 1
                self._dlq[ev.tenant_id].append(
                    DeadLetterRecord(
                        event_id=ev.event_id,
                        tenant_id=ev.tenant_id,
                        collection=ev.collection,
                        reason=str(exc),
                        raw_event=ev.model_dump(),
                    )
                )
                continue

            key = (ev.tenant_id, ev.doc_id)

            if ev.operation == CdcOperation.DELETE:
                await self._dispatch_delete(ev.tenant_id, ev.doc_id)
                self._sandbox_index.pop(key, None)
            elif ev.operation == CdcOperation.ACL_SYNC:
                existing = self._sandbox_index.get(key)
                if existing:
                    existing["allowed_roles"] = list(ev.allowed_roles)
                    for ch in existing["chunks"]:
                        ch["allowed_roles"] = list(ev.allowed_roles)
                    await self._dispatch_upsert(existing["chunks"])
            else:
                text_slices = deterministic_chunk_text(
                    canonical_text, max_chars=settings.chunk_max_chars
                )
                chunk_docs = [
                    {
                        "doc_id": ev.doc_id,
                        "chunk_id": f"{ev.doc_id}-C{idx + 1}",
                        "tenant_id": ev.tenant_id,
                        "allowed_roles": list(ev.allowed_roles),
                        "source_title": ev.source_title,
                        "page": idx + 1,
                        "entities": [ev.collection],
                        "edges": [],
                        "text": slice_text,
                    }
                    for idx, slice_text in enumerate(text_slices)
                ]
                await self._dispatch_upsert(chunk_docs)
                self._sandbox_index[key] = {
                    "allowed_roles": list(ev.allowed_roles),
                    "chunks": chunk_docs,
                }
                chunks_generated += len(chunk_docs)

            if ev.resume_token:
                self._checkpoints[f"{ev.tenant_id}:{ev.collection}"] = ev.resume_token
                latest_cp = ev.resume_token
            committed += 1

        return StreamBatchResponse(
            request_id=request_id,
            sink_mode="zatency_graph_http" if self.is_live_sink else "local_sandbox",
            events_received=len(events),
            events_committed=committed,
            events_routed_to_dlq=dlq_count,
            chunks_generated=chunks_generated,
            latest_checkpoint=latest_cp,
        )

    def get_dlq(self, tenant_id: str) -> list[DeadLetterRecord]:
        return list(self._dlq.get(tenant_id, []))

    def get_checkpoint(self, tenant_id: str, collection: str) -> str | None:
        return self._checkpoints.get(f"{tenant_id}:{collection}")

    def get_sandbox_doc(self, tenant_id: str, doc_id: str) -> dict | None:
        return self._sandbox_index.get((tenant_id, doc_id))

    async def _dispatch_upsert(self, chunk_docs: list[dict]) -> None:
        if not self.is_live_sink or not chunk_docs:
            return
        headers = {"Content-Type": "application/json"}
        if settings.graph_sink_key:
            headers["Authorization"] = f"Bearer {settings.graph_sink_key}"
        async with httpx.AsyncClient(timeout=15.0) as client:
            resp = await client.post(
                f"{settings.graph_sink_url.rstrip('/')}/v1/ingest",
                headers=headers,
                json={"documents": chunk_docs},
            )
            resp.raise_for_status()

    async def _dispatch_delete(self, tenant_id: str, doc_id: str) -> None:
        if not self.is_live_sink:
            return
        headers = {"Content-Type": "application/json"}
        if settings.graph_sink_key:
            headers["Authorization"] = f"Bearer {settings.graph_sink_key}"
        async with httpx.AsyncClient(timeout=15.0) as client:
            resp = await client.request(
                "DELETE",
                f"{settings.graph_sink_url.rstrip('/')}/v1/documents",
                headers=headers,
                json={"tenant_id": tenant_id, "doc_id": doc_id},
            )
            resp.raise_for_status()
