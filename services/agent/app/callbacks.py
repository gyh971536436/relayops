from __future__ import annotations

import httpx

from .models import StartRunRequest, StepEvent


class CallbackSink:
    def __init__(self, request: StartRunRequest) -> None:
        self.url = request.callback_url
        self.token = request.callback_token

    async def emit(self, event: StepEvent) -> None:
        if not self.url:
            return
        headers = {"X-RelayOps-Internal-Token": self.token or ""}
        # Callback delivery is best-effort here because Core persists the Run and
        # can reconcile it through GET /runs/{id}. Phase 4 will use Outbox for it.
        try:
            async with httpx.AsyncClient(timeout=3.0) as client:
                await client.post(self.url, headers=headers, json=event.model_dump(mode="json"))
        except httpx.HTTPError:
            return
