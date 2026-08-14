from uuid import uuid4

import httpx

from app.main import create_app


HEADERS = {"X-RelayOps-Internal-Token": "local-agent-callback-secret"}


async def test_wait_endpoint_returns_completed_run() -> None:
    transport = httpx.ASGITransport(app=create_app())
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
        response = await client.post("/api/v1/runs?wait=true", headers=HEADERS, json={
            "incident": {
                "incident_id": str(uuid4()), "room_id": str(uuid4()),
                "title": "order-service errors", "severity": "SEV1",
                "service_name": "order-service", "environment": "staging",
            }
        })
    assert response.status_code == 202
    body = response.json()
    assert body["status"] == "SUCCEEDED"
    assert len(body["results"]) == 4


async def test_verification_endpoint_is_async() -> None:
    transport = httpx.ASGITransport(app=create_app())
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
        response = await client.post("/api/v1/verifications", headers=HEADERS, json={
            "run_id": str(uuid4()), "tool_call_id": str(uuid4()),
            "incident": {"incident_id": str(uuid4()), "room_id": str(uuid4()), "title": "order rollback", "severity": "SEV1", "service_name": "order-service", "environment": "staging"},
            "callback_url": "http://localhost:8080/internal/v1/agent-runs/callback", "callback_token": "test",
        })
    assert response.status_code == 202


async def test_run_endpoint_requires_internal_token() -> None:
    transport = httpx.ASGITransport(app=create_app())
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
        response = await client.post("/api/v1/runs", json={"incident": {
            "incident_id": str(uuid4()), "room_id": str(uuid4()), "title": "test",
            "severity": "SEV3", "service_name": "order-service", "environment": "staging",
        }})
    assert response.status_code == 401


async def test_verification_rejects_callback_outside_core() -> None:
    transport = httpx.ASGITransport(app=create_app())
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
        response = await client.post("/api/v1/verifications", headers=HEADERS, json={
            "run_id": str(uuid4()), "tool_call_id": str(uuid4()),
            "incident": {"incident_id": str(uuid4()), "room_id": str(uuid4()), "title": "test", "severity": "SEV3", "service_name": "order-service", "environment": "staging"},
            "callback_url": "http://169.254.169.254/latest/meta-data", "callback_token": "test",
        })
    assert response.status_code == 422
