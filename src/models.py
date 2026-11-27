from enum import Enum
from typing import Any

from pydantic import BaseModel, Field


class CdcOperation(str, Enum):
    INSERT = "INSERT"
    UPDATE = "UPDATE"
    DELETE = "DELETE"
    ACL_SYNC = "ACL_SYNC"


class CdcEvent(BaseModel):
    event_id: str = Field(..., min_length=1)
    source_connector: str = Field(default="mongodb-change-stream", min_length=1)
    tenant_id: str = Field(default="default", min_length=1)
    collection: str = Field(..., min_length=1)
    operation: CdcOperation
    doc_id: str = Field(..., min_length=1)
    resume_token: str = Field(default="")
    allowed_roles: list[str] = Field(default_factory=lambda: ["employee"])
    source_title: str = Field(default="Operational Record")
    payload: dict[str, Any] = Field(default_factory=dict)


class CdcBatchRequest(BaseModel):
    events: list[CdcEvent] = Field(..., min_length=1, max_length=500)


class DeadLetterRecord(BaseModel):
    event_id: str
    tenant_id: str
    collection: str
    reason: str
    raw_event: dict[str, Any]


class StreamBatchResponse(BaseModel):
    request_id: str
    sink_mode: str
    events_received: int
    events_committed: int
    events_routed_to_dlq: int
    chunks_generated: int
    latest_checkpoint: str | None = None
