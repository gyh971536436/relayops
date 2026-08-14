"""HTTP 回调 Sink，将 Agent Step 和 Trace Event 上报给 Core。"""

from __future__ import annotations

import httpx

from .models import StartRunRequest, StepEvent


class CallbackSink:
    def __init__(self, request: StartRunRequest) -> None:
        """从调查请求取出回调地址与 fencing token，绑定到该 Run 的步骤上报。"""
        self.request = request
        self.url = request.callback_url
        self.token = request.callback_token
        self.required = request.callback_required

    async def emit(self, event: StepEvent) -> None:
        """把步骤事件 POST 到 Core；持久化任务要求回调成功，否则禁止推进 Checkpoint。"""
        if not self.url:
            return
        headers = {"X-RelayOps-Internal-Token": self.token or ""}
        if self.request.trace_id:
            headers["traceparent"] = f"00-{self.request.trace_id}-0000000000000001-01"
        # 旧版直接 Run 使用尽力投递；持久化 Worker 任务会设置 callback_required，
        # 回调丢失时禁止推进 Checkpoint。
        try:
            async with httpx.AsyncClient(timeout=3.0) as client:
                payload = event.model_dump(mode="json") | {
                    "task_id": str(self.request.task_id) if self.request.task_id else None,
                    "fencing_token": self.request.fencing_token,
                }
                response = await client.post(self.url, headers=headers, json=payload)
                response.raise_for_status()
        except httpx.HTTPError:
            if self.required:
                raise
