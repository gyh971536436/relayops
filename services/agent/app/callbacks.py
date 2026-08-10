from __future__ import annotations

import httpx

from .models import StartRunRequest, StepEvent


class CallbackSink:
    def __init__(self, request: StartRunRequest) -> None:
        self.request = request
        self.url = request.callback_url
        self.token = request.callback_token
        self.required = request.callback_required

    async def emit(self, event: StepEvent) -> None:
        if not self.url:
            return
        headers = {"X-RelayOps-Internal-Token": self.token or ""}
        if self.request.trace_id:
            headers["traceparent"] = f"00-{self.request.trace_id}-0000000000000001-01"
        # Legacy direct runs use best-effort delivery. Durable worker tasks set
        # callback_required so a missed callback prevents checkpoint advancement.
        try:
            async with httpx.AsyncClient(timeout=3.0) as client:
                response = await client.post(self.url, headers=headers, json=event.model_dump(mode="json"))
                response.raise_for_status()
        except httpx.HTTPError:
            if self.required:
                raise
