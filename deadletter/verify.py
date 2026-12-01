"""Verification: prove what was really processed, and that nothing doubled.

The verifier never trusts a recovery report on its own. It reads the sink's
effect ledger (the only durable record of an applied effect), the consumer
inbox, and the DLQ, then cross-checks every claim:

* ``processed``       logical events with exactly one durable effect.
* ``double_applied``  logical events written more than once -- always a bug.
* ``replayed``        logical events delivered more than once but applied once
                      (an idempotent retry/replay; safe, worth counting).
* ``missing``         produced events with no effect and no explicit
                      compensation/withhold decision -- always a bug.
* ``order_violations``adjacent effects out of producer order within an origin,
                      excluding events that carry an explicit compensation.
* ``claim_violations``recovery reports that overstated what they did.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Dict, Iterable, List, Optional, Set, Tuple

from .model import Message
from .recovery import RecoveryReport
from .sim import Broker


@dataclass
class Verification:
    processed: Dict[Tuple[str, int], int] = field(default_factory=dict)
    double_applied: List[Tuple[str, int]] = field(default_factory=list)
    replayed: List[Tuple[str, int]] = field(default_factory=list)
    missing: List[Tuple[str, int]] = field(default_factory=list)
    compensated: List[Tuple[str, int]] = field(default_factory=list)
    withheld: List[Tuple[str, int]] = field(default_factory=list)
    unrecoverable: List[Tuple[str, int]] = field(default_factory=list)
    order_violations: List[dict] = field(default_factory=list)
    claim_violations: List[str] = field(default_factory=list)
    pending: List[Tuple[str, int]] = field(default_factory=list)
    compensated_logicals: Set[Tuple[str, int]] = field(default_factory=set)

    @property
    def ok(self) -> bool:
        return not (self.double_applied or self.missing
                    or self.order_violations or self.claim_violations)

    def as_dict(self) -> dict:
        return {
            "processed_total": len(self.processed),
            "double_applied": self.double_applied,
            "replayed": self.replayed,
            "missing": self.missing,
            "compensated": self.compensated,
            "withheld": self.withheld,
            "unrecoverable": self.unrecoverable,
            "pending": self.pending,
            "order_violations": self.order_violations,
            "claim_violations": self.claim_violations,
        }

    def print(self) -> None:
        status = "OK" if self.ok else "FAIL"
        print(f"verify: {status}  processed={len(self.processed)} "
              f"double_applied={len(self.double_applied)} "
              f"replayed={len(self.replayed)} missing={len(self.missing)} "
              f"compensated={len(self.compensated)} "
              f"pending={len(self.pending)} "
              f"order_violations={len(self.order_violations)}")
        for name in ("double_applied", "missing", "replayed", "compensated",
                     "withheld", "unrecoverable", "pending",
                     "order_violations", "claim_violations"):
            values = getattr(self, name)
            if values:
                print(f"  {name}: {values}")


def verify(broker: Broker,
           reports: Optional[Iterable[RecoveryReport]] = None,
           expected: Optional[Iterable[Tuple[str, int]]] = None) -> Verification:
    """Cross-check the whole run against durable effects.

    ``expected`` defaults to every logical message the producers published.
    Producer re-publishes of the same logical event do not add expectations.
    """
    v = Verification()

    # 1. Effects actually applied, counted from the committed effect log.
    ledger = broker.sink.ledger
    seen: Dict[Tuple[str, int], int] = {}
    for message in ledger.messages():
        seen[message.logical()] = seen.get(message.logical(), 0) + 1
    for logical, count in seen.items():
        if count > 1:
            v.double_applied.append(logical)
        else:
            v.processed[logical] = 1
    for logical, count in ledger.duplicates_prevented.items():
        if count > 0 and logical not in seen:
            v.replayed.append(logical)

    # 2. Explicit non-effect outcomes.
    for comp in broker.sink.compensations:
        v.compensated.append(comp["logical"])
        v.compensated_logicals.add(comp["logical"])
    if reports is not None:
        for report in reports:
            for msg_id in report.withheld:
                v.withheld.append(_logical_of(broker, msg_id))
            for msg_id in report.unrecoverable:
                v.unrecoverable.append(_logical_of(broker, msg_id))

    # 3. Everything produced must be accounted for. An entry still sitting
    #    unresolved in the DLQ is known-pending, not lost: it stays eligible
    #    for a later recovery, so it is reported separately, not as missing.
    expected_logicals = set(expected) if expected is not None else _produced(broker)
    pending_logicals = {e.logical for e in broker.dlq.unresolved()}
    for msg in broker.parked.all():
        pending_logicals.add(msg.logical())
    accounted = set(v.processed) | set(v.compensated) | set(v.withheld) | \
        set(v.unrecoverable) | pending_logicals
    for logical in sorted(expected_logicals):
        if logical not in accounted:
            v.missing.append(logical)
    v.pending = sorted(pending_logicals)

    # 4. Ordering, per origin, excluding explicit compensations.
    by_origin: Dict[str, List[Message]] = {}
    for message in broker.sink.ledger.messages():
        if message.logical() in v.compensated_logicals:
            continue
        by_origin.setdefault(message.origin, []).append(message)
    for origin, msgs in by_origin.items():
        for prev, nxt in zip(msgs, msgs[1:]):
            if nxt.producer_seq < prev.producer_seq:
                v.order_violations.append({
                    "origin": origin,
                    "prev": prev.producer_seq,
                    "next": nxt.producer_seq,
                })

    # 5. A report may only claim recovered effects that truly exist.
    if reports is not None:
        for report in reports:
            for msg_id in report.recovered:
                if not _effect_for_id(broker, msg_id):
                    v.claim_violations.append(
                        f"{report.request_id}: claimed recovery of {msg_id} "
                        "but no effect exists")
            for msg_id in report.pending:
                if _effect_for_id(broker, msg_id):
                    v.claim_violations.append(
                        f"{report.request_id}: {msg_id} listed pending but "
                        "its effect exists")
    return v


def _produced(broker: Broker) -> Set[Tuple[str, int]]:
    seen: Set[Tuple[str, int]] = set()
    for kind, fields in broker.events:
        if kind == "published":
            seen.add((fields["producer"], fields["seq"]))
    return seen


def _logical_of(broker: Broker, msg_id: str) -> Tuple[str, int]:
    for entry in broker.dlq.entries():
        if entry.message.msg_id == msg_id:
            return entry.logical
    for message, _ in broker.deliveries:
        if message.msg_id == msg_id:
            return message.logical()
    return ("?", -1)


def _effect_for_id(broker: Broker, msg_id: str) -> bool:
    logical = _logical_of(broker, msg_id)
    return broker.sink.ledger.has(logical)
