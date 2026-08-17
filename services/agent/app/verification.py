"""只读恢复验证器，用于执行后的业务 SLO 检查。"""

from __future__ import annotations

import httpx

from .models import RunStatus, StartVerificationRequest, StepEvent, VerificationResult
from .tools import ObservabilitySource


class RecoveryVerifier:
    """受限的只读 Agent：观察动作后的 SLO，绝不修改系统。"""

    def __init__(self, source: ObservabilitySource) -> None:
        """绑定只读可观测性源，验证阶段不会调用任何写工具。"""
        self.source = source

    async def verify(self, request: StartVerificationRequest) -> VerificationResult:
        """观察动作后的错误率与版本，并把结果回调 Core 步骤接口。"""
        evidence = await self.source.metrics(request.incident)
        attributes = evidence[0].attributes if evidence else {}
        error_rate = float(attributes.get("error_rate", attributes.get("after", 1.0)))
        version = str(attributes.get("version", "unknown"))
        request_count = int(attributes.get("requests", 0))
        command_succeeded = str(attributes.get("rollback_status", "SUCCEEDED")).upper() == "SUCCEEDED"
        state_converged = version == "v41"
        slo_recovered = request_count >= 100 and error_rate <= 0.01
        recovered = command_succeeded and state_converged and slo_recovered
        summary = (
            f"Recovery verified: {version} served {request_count} requests at {error_rate:.1%} errors."
            if recovered else
            f"Recovery not yet verified: version={version}, requests={request_count}, error_rate={error_rate:.1%}."
        )
        result = VerificationResult(
            recovered=recovered, command_succeeded=command_succeeded,
            state_converged=state_converged, slo_recovered=slo_recovered,
            verification_window_seconds=request.verification_window_seconds,
            observed_version=version, error_rate=error_rate, request_count=request_count, summary=summary,
        )
        event = StepEvent(
            step_key=f"verification.{request.tool_call_id}", agent_name="verification", step_type="VERIFICATION",
            status=RunStatus.SUCCEEDED if recovered else RunStatus.PARTIAL, summary=summary,
            output=result.model_dump(mode="json"),
        )
        try:
            async with httpx.AsyncClient(timeout=3.0) as client:
                headers={"X-RelayOps-Internal-Token": request.callback_token}
                if request.trace_id: headers["traceparent"]=f"00-{request.trace_id}-0000000000000001-01"
                payload = event.model_dump(mode="json") | {
                    "task_id": str(request.task_id) if request.task_id else None,
                    "fencing_token": request.fencing_token,
                }
                response = await client.post(request.callback_url, headers=headers, json=payload)
                response.raise_for_status()
        except httpx.HTTPError:
            if request.callback_required:
                raise
        return result
