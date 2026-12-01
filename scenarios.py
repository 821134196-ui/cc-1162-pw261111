"""Named, reproducible scenarios exercising the races the task names.

Each scenario builds a fresh Broker, drives it through live consumption and
recovery, and verifies against durable effects. Success is never read off the
recovery report alone; ``verify`` cross-checks the effect ledger.

Run all:      python3 scenarios.py
Run one:      python3 scenarios.py lost-ack
Same seed ->  identical output.
"""

from __future__ import annotations

import sys
from typing import List, Tuple

from deadletter.runtime import Runtime, recover_block, recover_compensate
from deadletter.sim import Broker, BrokerConfig
from deadletter.verify import verify


def _make(seed: int, **cfg) -> Tuple[Broker, Runtime]:
    b = Broker(seed=seed, config=BrokerConfig(max_attempts=1, **cfg))
    return b, Runtime(b, freeze_on_dlq=True)


def _produce(b: Broker, rt: Runtime, producer: str, key: str, n: int,
             epoch: int = 0, outage_first: int = 0):
    outcomes = []
    for i in range(n):
        msg = b.publish(producer, f"{producer}-{key}-{i}", key)
        b.sink_down = i < outage_first
        outcomes.append((msg, rt.consume(msg, epoch)))
    b.sink_down = False
    return outcomes


# --------------------------------------------------------------------------
# Scenarios
# --------------------------------------------------------------------------

def scenario_block_basic():
    """A hole in a live key: block freezes, backfills, thaws, then drains."""
    b, rt = _make(11)
    live = _produce(b, rt, "orders", "acct-A", 4, outage_first=1)
    print("live:", [(m.producer_seq, o) for m, o in live])
    report, _ = recover_block(b, "R1", key="acct-A")
    report.print()
    print("parked:", [m.producer_seq for m in rt.parked.parked_for("acct-A")])
    print("drain:", [(m.producer_seq, o) for m, o in rt.drain("acct-A")])
    v = verify(b, [report])
    v.print()
    assert report.recovered and not b.sink.order_violations()
    return v, report


def scenario_producer_retry_race():
    """The producer re-publishes the same logical message during recovery."""
    b, rt = _make(12)
    msg = b.publish("pay", "charge-1", "cust-9")
    b.sink_down = True
    print("original:", rt.consume(msg))       # dead-lettered
    b.sink_down = False
    retry = b.publish_retry(msg)
    print("producer retry:", rt.consume(retry))  # parked (key frozen)
    report, _ = recover_block(b, "R1", key="cust-9")
    report.print()
    print("drain:", [(m.msg_id[:14], o) for m, o in rt.drain("cust-9")])
    v = verify(b, [report])
    v.print()
    assert b.sink.ledger.commits[msg.logical()] == 1, "effect applied twice"
    return v, report


def scenario_lost_ack():
    """The effect was written; the ack/receipt was never committed."""
    b, rt = _make(13)
    msg = b.publish("ship", "box-1", "wh-2")
    b.arm_ack_loss(1)
    print("first delivery (ack lost):", rt.consume(msg))
    print("broker redelivery:", rt.consume(msg))
    print("receipt after redelivery:", b.inbox.status(msg.msg_id))
    report, _ = recover_compensate(b, "R1", key="wh-2")
    report.print()
    v = verify(b, [report])
    v.print()
    assert b.sink.ledger.commits[msg.logical()] == 1, "effect applied twice"
    return v, report


def scenario_second_request():
    """The same recovery request, then a fresh one for the same entries."""
    b, rt = _make(14)
    live = _produce(b, rt, "inv", "sku-1", 3, outage_first=1)
    print("live:", [(m.producer_seq, o) for m, o in live])
    r1, _ = recover_block(b, "R1", key="sku-1")
    r1.print()
    rt.drain("sku-1")
    r2, _ = recover_block(b, "R1", key="sku-1")   # duplicate request id
    r2.print()
    r3, _ = recover_block(b, "R2", key="sku-1")   # nothing left to do
    r3.print()
    v = verify(b, [r1, r2, r3])
    v.print()
    assert r2.duplicate_request and r3.recovered == []
    return v, [r1, r2, r3]


def _aged_out_setup(seed: int):
    """Build a key whose predecessor checkpoint is past retention."""
    b, rt = _make(seed, checkpoint_retention_epochs=1)
    e1 = b.new_epoch()
    m1 = b.publish("bill", "loan-1-a", "loan-1")
    m2 = b.publish("bill", "loan-1-b", "loan-1")
    print("epoch1:", rt.consume(m1, e1), rt.consume(m2, e1))
    e2 = b.new_epoch()
    m3 = b.publish("bill", "loan-1-c", "loan-1")
    m4 = b.publish("bill", "loan-1-d", "loan-1")
    b.sink_down = True
    print("epoch2:", rt.consume(m3, e2), rt.consume(m4, e2))  # both dead-lettered
    b.sink_down = False
    # Burn epochs so epoch1's checkpoint (seq2) ages out of the as-of view.
    for _ in range(3):
        b.new_epoch()
    return b, rt, (m1, m2, m3, m4)


def scenario_checkpoint_aged_out():
    """Block fails closed; compensate withholds and compensates."""
    b, rt, msgs = _aged_out_setup(15)
    rb, _ = recover_block(b, "RB", key="loan-1")
    rb.print()
    v1 = verify(b, [rb])
    v1.print()
    print("block failed closed:", bool(rb.blocked), "recovered:", rb.recovered)
    rt.drain("loan-1")
    assert rb.blocked and not rb.recovered, "block must not insert past an unknown head"

    b2, rt2, msgs2 = _aged_out_setup(15)
    rc, _ = recover_compensate(b2, "RC", key="loan-1")
    rc.print()
    v2 = verify(b2, [rc])
    v2.print()
    print("compensate withheld:", rc.withheld)
    assert rc.withheld and rc.compensated, "compensate must withhold+compensate"
    return v1, v2


def scenario_append_compensate():
    """Compensate keeps live traffic moving; late replays are compensated."""
    b, rt = _make(16)
    # This Runtime keeps freeze off implicitly? Use a non-freezing runtime.
    rt = Runtime(b, freeze_on_dlq=False)
    live = _produce(b, rt, "evt", "stream-1", 5, outage_first=2)
    print("live:", [(m.producer_seq, o) for m, o in live])
    for i in range(2):
        print("later:", rt.produce_and_consume("evt", f"live-{i}", "stream-1"))
    report, _ = recover_compensate(b, "R1", key="stream-1")
    report.print()
    v = verify(b, [report])
    v.print()
    assert report.recovered and report.compensated
    return v, report


def scenario_double_apply_guard():
    """A hostile redelivery loop still yields exactly one committed effect."""
    b, rt = _make(17)
    msg = b.publish("ledger", "post-1", "gl-1")
    b.arm_ack_loss(1)
    for _ in range(5):
        rt.consume(msg)  # every retry sees a lost-looking receipt
    report, _ = recover_block(b, "R1", key="gl-1")
    report.print()
    v = verify(b, [report])
    v.print()
    assert b.sink.ledger.commits[msg.logical()] == 1
    return v, report


SCENARIOS = {
    "block-basic": scenario_block_basic,
    "producer-retry-race": scenario_producer_retry_race,
    "lost-ack": scenario_lost_ack,
    "second-request": scenario_second_request,
    "checkpoint-aged-out": scenario_checkpoint_aged_out,
    "append-compensate": scenario_append_compensate,
    "double-apply-guard": scenario_double_apply_guard,
}


def main(argv: List[str]) -> int:
    names = argv[1:] or list(SCENARIOS)
    failures: List[str] = []
    for name in names:
        print("=" * 72)
        print(name)
        print("=" * 72)
        results = SCENARIOS[name]()
        if not isinstance(results, tuple):
            results = (results,)
        for item in results:
            v = item if hasattr(item, "ok") else item[0]
            if not v.ok:
                failures.append(name)
    print("=" * 72)
    print("FAILED:" if failures else "ALL SCENARIOS PASSED", failures or "")
    return 1 if failures else 0


if __name__ == "__main__":
    sys.exit(main(sys.argv))
