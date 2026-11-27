"""Experiment-only bounded retries at a proven pre-tool boundary; library calls still raise."""
from agent.model import ModelTransportError


async def step_with_retry(workbench, head, retries=2):
    cursor = workbench.store.branch_at(head).branch_id
    for attempt in range(retries + 1):
        try:
            return await workbench.step(head)
        except ModelTransportError:
            progress = workbench.store.execution(cursor)
            if attempt == retries or progress["phase"] != "READY":
                raise
            head = workbench.store.branch(cursor).head_id
            print(f"explicit model retry={attempt + 1} context={head}; prior tools will not repeat", flush=True)


async def decide_with_retry(workbench, base, branches, retries=2, **budgets):
    for attempt in range(retries + 1):
        try:
            return await workbench.decide(base, branches, **budgets)
        except ModelTransportError:
            if attempt == retries:
                raise
            print(f"explicit convergence retry={attempt + 1}; only decision reads may repeat", flush=True)
