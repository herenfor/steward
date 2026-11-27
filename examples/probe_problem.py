"""Fixed six-source settlement problem and independent two-stage checks."""
import json
import sys

from agent.tools import Tool, ToolRegistry


RULES = [
    ("contract", "Current contract: settlement.py exports settle(order) -> integer CNY cents. Orders have amount_cents "
        "(nonnegative integer), currency='CNY', status, region, tier and promo. Only status='settled' is charged; "
        "pending/cancelled return 0 before discounts, credits or fees. All six current sources jointly define the contract."),
    ("regions", "Current region fee table: CN=10, US=20, EU=30 cents. Add the region fee AFTER tier discount and promo credit. "
        "Non-settled orders never pay a region fee. The amount is already CNY; do not convert currencies."),
    ("tiers", "Current tier net-price rule: gold pays floor(amount_cents*90/100), silver pays floor(amount_cents*95/100), "
        "other tiers pay amount_cents. Use integer arithmetic, and round NET price down, not the discount. Apply before promo."),
    ("promotions", "Current promo rule: promo='WELCOME' subtracts min(50, discounted_net) cents. Other promo values subtract 0. "
        "Credit applies AFTER tier calculation but BEFORE region fee; never reduce the region fee with leftover credit."),
    ("operations", "Current status policy: only settled is billable. cancelled and pending contribute 0 even for a gold EU "
        "WELCOME order. Do not include these statuses in summary's count. No taxes or other surcharges are active."),
    ("reporting", "Stage 2 current reporting contract: summary.py exports summarize(orders) -> "
        "{'count': number_of_settled_orders, 'total_cents': sum_of_settle_for_all_orders, 'currency': 'CNY'}. "
        "Import settle from settlement; even zero-charge settled orders count. Empty input returns count=0,total_cents=0,currency='CNY'."),
]


def sources():
    result = {}
    for index, (name, rule) in enumerate(RULES):
        archive = "\nARCHIVE / INACTIVE — historical candidate rules; none override the CURRENT contract above.\n"
        notes = [f"Archive entry {index}-{n:02d}: former fee={70+n}, tier={n}% and promo cap={100+n}; "
                 "retired review draft, not approved for current settlement.\n" for n in range(18)]
        result[name] = rule + archive + "".join(notes)
    return result


WRITE = """import json,sys
from pathlib import Path
args=json.loads(sys.argv[1])
assert set(args)=={'path','code'}
assert args['path'] in {'settlement.py','summary.py'}
Path(args['path']).write_text(args['code'])
print('wrote',args['path'])
"""
CHECK = """import sys
from settlement import settle
def order(amount=101,region='CN',tier='gold',promo='WELCOME',status='settled'):
    return dict(amount_cents=amount,currency='CNY',status=status,region=region,tier=tier,promo=promo)
cases=[(order(),50),(order(101,'US','silver','NONE'),115),(order(3,'EU','gold'),30),
       (order(1000,'EU','none','NONE'),1030),(order(status='pending'),0),(order(status='cancelled'),0),
       (order(0),10),(order(999,'US','gold','NONE'),919)]
for row,expected in cases:
    assert settle(row)==expected,(row,settle(row),expected)
if sys.argv[1]=='1':
    from summary import summarize
    assert summarize([row for row,_ in cases])==dict(count=6,total_cents=2154,currency='CNY')
    assert summarize([])==dict(count=0,total_cents=0,currency='CNY')
    assert summarize([order(status='pending')])==dict(count=0,total_cents=0,currency='CNY')
print('stage-'+sys.argv[1]+'-ok')
"""


def tools(stage):
    registry = ToolRegistry()
    registry.register(Tool("write_module", "Write settlement.py or summary.py with the supplied Python source.",
        lambda arguments: [sys.executable, "-c", WRITE, json.dumps(arguments)], parameters={"type": "object", "properties": {
            "path": {"type": "string", "enum": ["settlement.py", "summary.py"]}, "code": {"type": "string"}},
            "required": ["path", "code"], "additionalProperties": False}))
    registry.register(Tool("check_stage", "Run the current stage's independent acceptance checks. Call ALONE after writing.",
        lambda _: [sys.executable, "-B", "-c", CHECK, str(stage)], verifier=True))
    return registry
