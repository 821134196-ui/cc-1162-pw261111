"""Compare block vs compensate on the same fault profile.

For each seed we build two identical brokers (same events), run one strategy
on each, and report the trade-off the task asks about:

* recovered      how many dead letters were truly applied exactly once
* missing        produced events with no effect and no explicit decision
* ordered?       whether effects stayed in producer order
* live_stalled   how many live messages were parked (block loses availability)
* compensated    effects that were applied but flagged out of order
* pending        dead letters left deliberately unresolved (fail-closed)

Run: python3 bench.py [--seeds N]
"""

from __future__ import annotations

import argparse
import random
import statistics
from dataclasses import dataclass

from deadletter.runtime import Runtime, recover_block, recover_compensate
from deadletter.sim import Broker, BrokerConfig
from deadletter.verify import verify


@dataclass
class Row:
    seed: int
    strategy: str
    recovered: int
    compensated: int
    missing: int
    ordered: bool
    parked: int
    ok: bool
    pending: int


def run_case(seed: int, strategy: str) -> Row:
    rng = random.Random(seed)
    retention = rng.randint(1, 4)
    b = Broker(seed=seed, config=BrokerConfig(max_attempts=1,
                                              checkpoint_retention_epochs=retention))
    freeze = strategy == "block"
    rt = Runtime(b, freeze_on_dlq=freeze)
    for step in range(rng.randint(4, 12)):
        key = rng.choice(["acct-1", "acct-2", "acct-3"])
        msg = b.publish("svc", f"{step}", key)
        b.sink_down = rng.random() < 0.25
        if rng.random() < 0.2:
            b.arm_ack_loss(1)
        rt.consume(msg, b.max_epoch)
        b.sink_down = False
        if rng.random() < 0.15:
            rt.consume(b.publish_retry(msg), b.max_epoch)

    report = None
    if b.dlq.unresolved():
        if strategy == "block":
            report, _ = recover_block(b, f"R{seed}")
        else:
            report, _ = recover_compensate(b, f"R{seed}")
        for key in ("acct-1", "acct-2", "acct-3"):
            rt.drain(key)
    v = verify(b, [report] if report else [])
    return Row(
        seed=seed,
        strategy=strategy,
        recovered=len(report.recovered) if report else 0,
        compensated=len(report.compensated) if report else 0,
        missing=len(v.missing),
        ordered=not v.order_violations,
        parked=b.parked.total(),
        ok=v.ok,
        pending=len(v.pending),
    )


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--seeds", type=int, default=200)
    args = ap.parse_args()

    rows = []
    for seed in range(args.seeds):
        for strategy in ("block", "compensate"):
            rows.append(run_case(seed, strategy))

    print(f"{'strategy':<12}{'cases':>7}{'ok':>6}{'recovered':>11}"
          f"{'compensated':>13}{'pending':>9}{'missing':>9}{'ordered':>9}"
          f"{'parked':>8}")
    for strategy in ("block", "compensate"):
        sub = [r for r in rows if r.strategy == strategy]
        print(f"{strategy:<12}{len(sub):>7}{sum(r.ok for r in sub):>6}"
              f"{statistics.mean(r.recovered for r in sub):>11.1f}"
              f"{statistics.mean(r.compensated for r in sub):>13.1f}"
              f"{statistics.mean(r.pending for r in sub):>9.1f}"
              f"{sum(r.missing for r in sub):>9}"
              f"{sum(r.ordered for r in sub):>9}"
              f"{statistics.mean(r.parked for r in sub):>8.1f}")

    failures = [r for r in rows if not r.ok]
    if failures:
        print(f"\n{len(failures)} failing cases; first few:")
        for r in failures[:9]:
            print(r)
        return 1
    print("\nAll cases satisfy: exactly-once effects, nothing silently missing.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
