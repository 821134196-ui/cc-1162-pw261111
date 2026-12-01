"""Replay-first dead-letter recovery: two strategies, both replayable.

Shared safety frame (both strategies):

* Recovered messages are written to a **derived** lane key
  ``<origin>:r<epoch>``, never dumped back onto the live origin key. A DLQ
  entry keeps its immutable delivery id, so replaying the same entry twice
  cannot add a second copy: the derive step is stable and the sink ledger
  dedupes by logical identity.

* Every candidate is checked against the consumer's durable receipt *and* the
  sink's effect ledger before and after delivery. A present effect is a
  duplicate, full stop -- not "probably". A lost ack is probed, never blindly
  re-applied.

* Sink outages leave an attempt *pending*; nothing is marked done that was not
  written, and the entry stays in the DLQ for a later recovery request.

* A message counts as *recovered* only if it originated in the DLQ and its
  effect is verifiably present. A producer retry arriving by another path is
  ``already_done``/``duplicate`` and contributes nothing to the recovered
  count.

The contrast the task asks for:

* ``block``       quiesce the key until the gap is filled. While the key is
                  frozen, live traffic is parked rather than allowed to
                  overtake; recovery consumes entries in seq order and halts at
                  the first one it cannot confirm. Strong order, low
                  availability.

* ``compensate``  keep appending. Live traffic keeps flowing on the origin key;
                  recovered messages are inserted in seq order into a derived
                  lane. A late insert is an explicit *compensation*, not a
                  silent reorder. If the lane head is unknown (checkpoint aged
                  out) or has an unfilled hole, the message is withheld from
                  replay and compensated instead of being interleaved blindly.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Dict, List, Optional, Set, Tuple

from .model import DeadLetterEntry, Message
from .sim import Broker


def derived_key(origin: str, epoch: int) -> str:
    return f"{origin}:r{epoch}"


@dataclass
class RecoveryReport:
    request_id: str
    strategy: str
    epoch: int
    keys: List[str]
    recovered: List[str] = field(default_factory=list)
    already_done: List[str] = field(default_factory=list)
    duplicates: List[str] = field(default_factory=list)
    compensated: List[str] = field(default_factory=list)
    withheld: List[str] = field(default_factory=list)
    blocked: List[Tuple[str, str]] = field(default_factory=list)
    pending: List[str] = field(default_factory=list)
    unrecoverable: List[str] = field(default_factory=list)
    notes: List[str] = field(default_factory=list)
    duplicate_request: bool = False

    @property
    def ok(self) -> bool:
        return not self.pending and not self.blocked and not self.unrecoverable

    def to_dict(self) -> dict:
        return {
            "request_id": self.request_id,
            "strategy": self.strategy,
            "epoch": self.epoch,
            "keys": self.keys,
            "recovered": self.recovered,
            "already_done": self.already_done,
            "duplicates": self.duplicates,
            "compensated": self.compensated,
            "withheld": self.withheld,
            "blocked": self.blocked,
            "pending": self.pending,
            "unrecoverable": self.unrecoverable,
            "notes": self.notes,
            "duplicate_request": self.duplicate_request,
        }

    def print(self) -> None:
        print(f"[{self.request_id}] strategy={self.strategy} epoch={self.epoch}")
        for name in ("recovered", "already_done", "duplicates", "compensated",
                     "withheld", "blocked", "pending", "unrecoverable"):
            values = getattr(self, name)
            if values:
                print(f"  {name}: {values}")
        for note in self.notes:
            print(f"  note: {note}")


class Recovery:
    """Common machinery. Subclasses choose lane safety and lane ordering."""

    strategy = "base"

    def __init__(self, broker: Broker) -> None:
        self.broker = broker
        self._processed_requests: Set[str] = set()
        self._resolved: Set[Tuple[str, int]] = set()
        self._attempted: Set[Tuple[str, int]] = set()
        self._open_keys: Set[str] = set()

    # -- entry point -------------------------------------------------------

    def recover(self, request_id: str,
                entries: List[DeadLetterEntry]) -> RecoveryReport:
        keys = sorted({e.order_key for e in entries})
        report = RecoveryReport(request_id=request_id, strategy=self.strategy,
                                epoch=-1, keys=keys)
        if request_id in self._processed_requests:
            self.broker.log("duplicate_recovery_request", request=request_id)
            report.duplicate_request = True
            report.notes.append("duplicate recovery request ignored; state untouched")
            return report
        self._processed_requests.add(request_id)

        report.epoch = self.broker.new_epoch()
        self._open_keys = set(keys)
        usable = self._quarantine(entries, report)
        by_key: Dict[str, List[DeadLetterEntry]] = {}
        for entry in usable:
            by_key.setdefault(entry.order_key, []).append(entry)
        for key in sorted(by_key):
            self._recover_key(key, by_key[key], report.epoch, report)

        for logical in self._resolved:
            self.broker.dlq.resolve(logical, request_id)
        return report

    def _quarantine(self, entries: List[DeadLetterEntry],
                    report: RecoveryReport) -> List[DeadLetterEntry]:
        usable: List[DeadLetterEntry] = []
        for entry in entries:
            if entry.message.payload == "<truncated>":
                report.unrecoverable.append(entry.message.msg_id)
                report.notes.append(
                    f"entry {entry.entry_id} quarantined: truncated payload; "
                    "its sequence cannot be trusted, so it is never repaired by guess")
                continue
            usable.append(entry)
        return usable

    # -- per-key strategy hook --------------------------------------------

    def _recover_key(self, key: str, entries: List[DeadLetterEntry], epoch: int,
                     report: RecoveryReport) -> None:
        raise NotImplementedError

    # -- shared delivery primitives ---------------------------------------

    def _effect_present(self, message: Message) -> bool:
        return self.broker.sink.ledger.contains(message)

    def _deliver(self, message: Message, epoch: int, report: RecoveryReport) -> str:
        """Deliver one DLQ message into the derived lane.

        Returns one of: recovered | already_done | duplicate | orphan | pending.

        The order of checks matters. A *committed effect* is trusted and never
        rewritten. An *orphaned reservation* has an unknown effect and is
        surfaced, never guessed. Only then do we attempt a write, and the
        outcome of that write -- not an assumption -- decides the label.
        """
        lane_msg = message.with_order_key(derived_key(message.order_key, epoch))
        logical = message.logical()

        if self._effect_present(message):
            if self.broker.inbox.status(message.msg_id) == "done":
                report.already_done.append(message.msg_id)
                self._resolved.add(logical)
                return "already_done"
            # Effect is durable but the receipt never committed (lost ack).
            # Re-deliver: the ledger dedupes, and the consumer finally records
            # completion. This is a duplicate attempt, not a fresh recovery.
            self.broker.try_deliver(lane_msg, epoch)
            report.duplicates.append(message.msg_id)
            report.notes.append(
                f"{message.msg_id}: effect present without receipt (lost ack); "
                "probing the same delivery id, counted as duplicate not recovery")
            self._resolved.add(logical)
            return "duplicate"

        if logical in self.broker.sink.reservations:
            # The producer reserved and may or may not have written. We cannot
            # prove either outcome, so we do not guess: mark it unknown and
            # leave it for the operator / a later verified retry.
            report.pending.append(message.msg_id)
            report.notes.append(
                f"{message.msg_id}: reservation exists with no committed effect "
                "(orphan); effect unknown, not applied")
            return "orphan"

        outcome = self.broker.try_deliver(lane_msg, epoch)
        if outcome in ("applied", "applied_lost_ack"):
            report.recovered.append(message.msg_id)
            self._resolved.add(logical)
            return "recovered"
        if outcome == "duplicate":
            report.already_done.append(message.msg_id)
            self._resolved.add(logical)
            return "already_done"
        report.pending.append(message.msg_id)
        return "pending"

    # -- origin bookkeeping ------------------------------------------------

    def _max_applied_seq(self, origin: str) -> int:
        best = 0
        for msg in self.broker.sink.ledger.messages():
            if msg.origin == origin and msg.producer_seq > best:
                best = msg.producer_seq
        return best

    def _advance_origin(self, key: str, seq: int, epoch: int) -> None:
        ck, known = self.broker.checkpoint_before(key, epoch)
        if known and ck is not None and seq == ck + 1:
            self.broker.inbox.advance_checkpoint(key, seq, epoch)
            self.broker.log("origin_checkpoint_advanced", key=key, seq=seq)


# --------------------------------------------------------------------------
# Strategy 1: block the key until the gap is filled
# --------------------------------------------------------------------------

class BlockRecovery(Recovery):
    strategy = "block"

    def _recover_key(self, key: str, entries: List[DeadLetterEntry], epoch: int,
                     report: RecoveryReport) -> None:
        self.broker.frozen.add(key)
        self.broker.log("key_frozen", key=key, epoch=epoch)
        ordered = sorted(entries, key=lambda e: e.producer_seq)
        head = ordered[0].producer_seq
        head_ck, known = self.broker.checkpoint_before(key, epoch)

        # Fail closed: if the predecessor's position cannot be proven, do not
        # insert at all. The key stays frozen and every entry stays pending.
        if not known or (head_ck is not None and head > head_ck + 1):
            reason = ("head checkpoint aged out" if not known
                      else f"hole before seq {head}")
            report.blocked.append((key, reason))
            for entry in ordered:
                report.pending.append(entry.message.msg_id)
            report.notes.append(
                f"{key}: cannot prove the gap is contiguous ({reason}); "
                "block strategy refuses to insert and keeps the key frozen")
            return

        halted: Optional[str] = None
        try:
            for entry in ordered:
                msg = entry.message
                if msg.logical() in self._resolved:
                    continue
                self._attempted.add(msg.logical())
                status = self._deliver(msg, epoch, report)
                if status == "pending":
                    # A later seq must not be applied over this hole. Halt the
                    # lane; the key stays frozen and the entry stays in the DLQ.
                    halted = msg.msg_id
                    break
                if status == "recovered":
                    self._advance_origin(key, msg.producer_seq, epoch)
        finally:
            if halted is None:
                self.broker.frozen.discard(key)
                self.broker.log("key_thawed", key=key, epoch=epoch)
        if halted is not None:
            report.blocked.append((key, f"unconfirmed head {halted}"))
            report.notes.append(
                f"{key}: halted at unconfirmed {halted}; key kept frozen so "
                "live traffic cannot overtake the gap")


# --------------------------------------------------------------------------
# Strategy 2: append into a derived lane, compensate what cannot be ordered
# --------------------------------------------------------------------------

class CompensateRecovery(Recovery):
    strategy = "compensate"

    def _recover_key(self, key: str, entries: List[DeadLetterEntry], epoch: int,
                     report: RecoveryReport) -> None:
        ordered = sorted(entries, key=lambda e: e.producer_seq)
        head = ordered[0].producer_seq
        head_ck, known = self.broker.checkpoint_before(key, epoch)
        unsafe = not known or (head_ck is not None and head > head_ck + 1)

        if unsafe:
            reason = ("head checkpoint aged out" if not known
                      else f"hole before seq {head}")
            report.blocked.append((key, reason))
            for entry in ordered:
                msg = entry.message
                if msg.logical() in self._resolved:
                    continue
                if self._effect_present(msg):
                    # It already happened by some other path; cannot withhold it.
                    report.already_done.append(msg.msg_id)
                    self._resolved.add(msg.logical())
                    continue
                # Do not interleave an unverifiable seq into the live lane.
                self.broker.sink.compensate(msg, reason)
                report.withheld.append(msg.msg_id)
                report.compensated.append(msg.msg_id)
                self._resolved.add(msg.logical())
                report.notes.append(
                    f"{msg.msg_id}: withheld from replay and compensated ({reason})")
            return

        for entry in ordered:
            msg = entry.message
            if msg.logical() in self._resolved:
                continue
            late_by = self._max_applied_seq(key) - msg.producer_seq
            status = self._deliver(msg, epoch, report)
            if status == "recovered":
                self._advance_origin(key, msg.producer_seq, epoch)
                if late_by > 0:
                    # Appended behind already-applied work: the effect is
                    # applied, but downstream must reconcile the ordering.
                    self.broker.sink.compensate(msg, f"late by {late_by} seq")
                    report.compensated.append(msg.msg_id)
                    report.notes.append(
                        f"{msg.msg_id}: appended {late_by} seq late; "
                        "compensation recorded")
