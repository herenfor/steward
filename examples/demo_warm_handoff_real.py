"""Same invoice task/checks as demo_handoff_real, with contract and upstream files preloaded.

    PYTHONPATH=. .venv/bin/python examples/demo_warm_handoff_real.py

The historical control used 20 turns; successor first writes were at turns 4/4/5.
No generated summaries. Offline tests replace model(), while tools and checks stay real.
"""
import asyncio
import tempfile
from pathlib import Path

from examples.demo_context_steps_real import model
from examples.demo_handoff_real import demo as run_invoice


async def demo(root):
    return await run_invoice(root, warm=True, model_factory=model)


if __name__ == "__main__":
    root = Path(tempfile.mkdtemp(prefix="steward-warm-handoff-real-"))
    print(f"evidence: {root}", flush=True)
    asyncio.run(demo(root))
