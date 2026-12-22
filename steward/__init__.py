"""Steward v2: a six-module microkernel with one snapshot graph underneath.

Surface: a clean system prompt, six plain-text tools and a streaming model
client.  Underwater: content-addressed Bonsai snapshots, an append-only
causal node graph, anchored claims, receipts, folding and diskless forks.
"""
__version__ = "2.10.0"

from . import _platform

# Do this before importing any module that unconditionally imports ``fcntl``
# or uses POSIX-only open flags.  Unsupported interpreters can therefore still
# import ``steward`` and run ``steward doctor`` for an honest diagnosis.
PLATFORM = _platform.preflight()

if PLATFORM["ok"]:
    from . import snapshots
    from .dag import Branch, CausalState, Store
    from .llm import (
        ModelHTTPError,
        ModelReply,
        ModelResponseError,
        ModelTransportError,
        OpenAIStreamClient,
        RequestRecord,
        Telemetry,
        ToolCall,
        Usage,
    )
    from .loop import RunResult, StepResult, run_branch, step
    from .paths import ExecutionPolicy, ReadMount
    from .snapshots import (
        capture,
        changed_files,
        list_files,
        materialize,
        read_text,
        tree_diff,
        tree_stats,
    )
    from .tools import DEFAULT_SYSTEM_PROMPT, ApprovalRequest, Effect, Invocation, RoutedTools, Tools, Write, route_tools
    from .workflows import (
        InplaceResult,
        ProbeResult,
        RaceResult,
        ReviewResult,
        SolveResult,
        blind_review,
        run_probe,
        run_turn_inplace,
        solve_with_review,
        speculative_race,
    )

    __all__ = [
        "__version__",
        "Branch", "Store", "snapshots",
        "capture", "read_text", "list_files", "tree_diff", "changed_files",
        "materialize", "tree_stats",
        "DEFAULT_SYSTEM_PROMPT", "Tools", "Invocation", "Write", "ApprovalRequest", "Effect", "CausalState",
        "RoutedTools", "route_tools", "ExecutionPolicy", "ReadMount",
        "OpenAIStreamClient", "ModelReply", "ToolCall", "Usage", "Telemetry",
        "RequestRecord", "ModelTransportError", "ModelHTTPError", "ModelResponseError",
        "step", "run_branch", "StepResult", "RunResult",
        "run_probe", "blind_review", "solve_with_review", "speculative_race",
        "run_turn_inplace", "ProbeResult", "ReviewResult", "SolveResult", "RaceResult",
        "InplaceResult",
    ]
else:
    # Keep the diagnostic importable, but do not pretend that the normal
    # microkernel surface is available on an unsupported platform.
    __all__ = ["__version__", "PLATFORM"]
