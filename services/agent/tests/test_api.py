from uuid import uuid4

import httpx

from app.main import create_app


async def test_wait_endpoint_returns_completed_run() -> None:
    transport = httpx.ASGITransport(app=create_app())
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
        response = await client.post("/api/v1/runs?wait=true", json={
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
        response = await client.post("/api/v1/verifications", json={
            "run_id": str(uuid4()), "tool_call_id": str(uuid4()),
            "incident": {"incident_id": str(uuid4()), "room_id": str(uuid4()), "title": "order rollback", "severity": "SEV1", "service_name": "order-service", "environment": "staging"},
            "callback_url": "http://127.0.0.1:1/callback", "callback_token": "test",
        })
    assert response.status_code == 202
