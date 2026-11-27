"""Controlled read-only protocol turns shared by convergence and conversation."""
from agent_runtime.batch import TaskSpec

from .decision import validate_calls
from .model import ModelResponseError
from .observation import complete


async def validate_submission(runner, task_id, validate, *, requested, observed, unexpected):
    """Validation executes through the same runner as all other tool operations."""
    requested()
    report = await runner.run([TaskSpec(task_id, validate, 5)])
    record = report.records[0]
    observed(record)
    if record.state.value == "SUCCEEDED":
        return record.result
    if isinstance(record.error, ModelResponseError):
        raise record.error
    raise RuntimeError(unexpected(record)) from record.error


async def drive(*, model, runner, trace, messages, tools, reader, max_steps, max_repairs,
                submit_name, packet, scope, namespace, observed, submit, rejected,
                repair_exhausted, steps_exhausted, mixed_error, validate_submit_envelope=True):
    """Only protocol errors are repairable; storage/runtime failures escape unchanged.

    Caller adapters retain their existing packet provenance, trace payloads, feedback
    envelopes, exception classes and persistence boundaries.
    """
    if hasattr(model, "with_tools"):
        model = model.with_tools(tools)
    repairs = 0
    for step in range(1, max_steps + 1):
        reply = None
        try:
            reply = await complete(model, packet(step, repairs), trace, **scope(step))
            observed(reply, step)
            if reply.tool_calls:
                if any(call.name == submit_name for call in reply.tool_calls):
                    if validate_submit_envelope:
                        validate_calls(reply)
                        if len(reply.tool_calls) != 1:
                            raise ModelResponseError(mixed_error)
                else:
                    validate_calls(reply)
                    await reader.fill(messages, reply, runner, namespace(step))
                    continue
            return await submit(reply, step)
        except ModelResponseError as error:
            repairs += 1
            rejected(reply, error, step, repairs, repairs <= max_repairs and step < max_steps)
            if repairs > max_repairs:
                raise repair_exhausted(error) from error
    raise steps_exhausted()
