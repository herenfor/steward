"""One context turn; the executor retains no branch continuation state."""
from __future__ import annotations

import time
from dataclasses import dataclass

from agent_runtime.batch import BatchReport

from .loop import assistant_message
from .model import ModelTransportError
from .observation import complete
from .packet import ContextPacket


@dataclass(frozen=True)
class ContextStepResult:
    context_id: str
    state: str
    steps: int
    text: str
    report: BatchReport | None = None

    @property
    def done(self) -> bool:
        """The model stopped; this is not proof that its implementation is correct."""
        return self.state == "COMPLETE"


async def advance(executor, store, context_id, registry) -> ContextStepResult:
    from .attestation import RecordingTools
    from .views import find_view
    view = find_view(store, store.branch_at(context_id).branch_id)
    if view and any(not registry.is_verifier(name) for name in view.required_verifiers):
        raise ValueError("required_verifiers must select tools registered with verifier=True")
    claim = store.claim_step(context_id, executor.max_steps, executor.max_retries)
    context = store.execution_context(claim.branch_id)
    try:
        model = executor.model
        definitions = registry.definitions()
        if hasattr(model, "with_tools"):
            model = model.with_tools(definitions)
        packet = ContextPacket.from_context(context, definitions, step=claim.step)
        started = time.monotonic()
        try:
            reply = await complete(model, packet, executor.trace, branch_id=claim.branch_id, step=claim.step)
        except ModelTransportError as error:
            store.release_model_step(claim)
            executor.trace.record("model_error", branch_id=claim.branch_id, step=claim.step,
                                  error=str(error), phase="READY")
            raise
        executor.trace.record("model", step=claim.step, branch_id=claim.branch_id,
                              text=reply.text, elapsed=time.monotonic() - started,
                              tool_calls=[c.name for c in reply.tool_calls])
        assistant = assistant_message(reply)
        report = None
        receipts = []
        if reply.tool_calls:
            # Commit the original intent before any tool can cause external effects.
            context.append([assistant])
            if hasattr(registry, "prepare_calls"):
                registry.prepare_calls(reply.tool_calls)
            recorded = RecordingTools(registry, reply.tool_calls)
            report, messages = await executor._execute_tools(
                reply, recorded, claim.step, claim.failures,
                namespace=f"{claim.branch_id}:", max_retries=claim.max_retries)
            receipts = recorded.receipts(report)
        else:
            messages = [assistant]
        branch = store.complete_step(claim, messages, claim.failures, done=not reply.tool_calls, attestations=receipts,
                                     probe_action=getattr(registry, "probe_action", None),
                                     trap_action=getattr(registry, "trap_action", None))
    except BaseException:
        # A caught failure and a process crash are both unsafe to replay automatically.
        if (store.branch(claim.branch_id).state == "RUNNING"
                and store.execution(claim.branch_id)["phase"] != "READY"):
            store.finish(claim.branch_id, "UNKNOWN")
        raise
    text = f"达到最大步数 {claim.max_steps}" if branch.state == "INCOMPLETE" else reply.text
    executor.trace.record("context_step", branch_id=claim.branch_id, context_id=branch.head_id,
                          step=claim.step, state=branch.state)
    return ContextStepResult(branch.head_id, branch.state, claim.step, text, report)
