from fastapi.testclient import TestClient

from src.main import app, pipeline

client = TestClient(app)


def test_health_and_readiness() -> None:
    assert client.get("/health").status_code == 200
    assert client.get("/ready").status_code == 200


def test_cdc_insert_acl_sync_and_delete_lifecycle() -> None:
    # 1. INSERT operational policy mutation
    ins = client.post(
        "/v1/cdc/events",
        json={
            "events": [
                {
                    "event_id": "evt-101",
                    "source_connector": "mongodb-change-stream",
                    "tenant_id": "fin-corp",
                    "collection": "policies",
                    "operation": "INSERT",
                    "doc_id": "POL-88",
                    "resume_token": "82674A0001",
                    "allowed_roles": ["compliance"],
                    "source_title": "RBI Data Localization Circular",
                    "payload": {
                        "title": "Payment Data Localization",
                        "body": "All payment system data must be stored in servers located in India.",
                    },
                }
            ]
        },
    )
    assert ins.status_code == 200
    assert ins.json()["events_committed"] == 1
    assert ins.json()["chunks_generated"] == 1
    assert pipeline.get_checkpoint("fin-corp", "policies") == "82674A0001"

    # 2. ACL_SYNC updates document permissions in real time
    acl = client.post(
        "/v1/cdc/events",
        json={
            "events": [
                {
                    "event_id": "evt-102",
                    "tenant_id": "fin-corp",
                    "collection": "policies",
                    "operation": "ACL_SYNC",
                    "doc_id": "POL-88",
                    "resume_token": "82674A0002",
                    "allowed_roles": ["compliance", "auditor"],
                }
            ]
        },
    )
    assert acl.status_code == 200
    doc_state = pipeline.get_sandbox_doc("fin-corp", "POL-88")
    assert doc_state is not None
    assert "auditor" in doc_state["allowed_roles"]

    # 3. DELETE purges stale document from vector store
    dele = client.post(
        "/v1/cdc/events",
        json={
            "events": [
                {
                    "event_id": "evt-103",
                    "tenant_id": "fin-corp",
                    "collection": "policies",
                    "operation": "DELETE",
                    "doc_id": "POL-88",
                    "resume_token": "82674A0003",
                }
            ]
        },
    )
    assert dele.status_code == 200
    assert pipeline.get_sandbox_doc("fin-corp", "POL-88") is None


def test_schema_drift_routes_malformed_event_to_dlq() -> None:
    res = client.post(
        "/v1/cdc/events",
        json={
            "events": [
                {
                    "event_id": "evt-bad-1",
                    "tenant_id": "drift-tenant",
                    "collection": "policies",
                    "operation": "INSERT",
                    "doc_id": "POL-BROKEN",
                    "payload": {"title": "Missing body field"},
                }
            ]
        },
    )
    assert res.status_code == 200
    body = res.json()
    assert body["events_committed"] == 0
    assert body["events_routed_to_dlq"] == 1

    dlq_res = client.get("/v1/dlq/drift-tenant")
    dlq_items = dlq_res.json()
    assert len(dlq_items) == 1
    first_dlq = next(iter(dlq_items))
    assert first_dlq["event_id"] == "evt-bad-1"
