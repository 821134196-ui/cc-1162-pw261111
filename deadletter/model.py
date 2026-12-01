"""Core message model: identity, effect ledger, consumer inbox, dead-letter queue.

ASCII-only source on purpose: this machine runs Python 3.11 under the POSIX
locale, and non-ASCII literals in source fail to decode without UTF-8 mode.
"""

from __future__ import annotations

import hashlib
import itertools
import json
from dataclasses import dataclass, field
from typing import Dict, List, Optional, Tuple


# --------------------------------------------------------------------------
# Identity
# --------------------------------------------------------------------------

@dataclass(frozen=True)
class Message:
    """An immutable message record.

    ``msg_id`` is the *delivery* identity: a producer retry reuses the logical
    content but may rebuild the id, so it is not enough on its own.
    ``(producer, producer_seq)`` is the *logical* identity. Two deliveries with
    the same logical identity are the same business event, full stop.
    """

    msg_id: str
    producer: str
    producer_seq: int
    order_key: str
    payload: str
    origin: str = ""

    def logical(self) -> Tuple[str, int]:
        return (self.producer, self.producer_seq)

    def content_hash(self) -> str:
        """Business-content identity, deliberately excluding ``order_key``.

        A recovery may rewrite the routing key (into a derived lane); that must
        not change which business event this is.
        """
        raw = json.dumps(
            [self.producer, self.producer_seq, self.payload], separators=(",", ":")
        ).encode("utf-8")
        return hashlib.sha256(raw).hexdigest()[:16]

    def __post_init__(self) -> None:
        # A derived lane key never changes the business origin key.
        if not self.origin:
            object.__setattr__(self, "origin", self.order_key)

    def with_order_key(self, order_key: str) -> "Message":
        return Message(self.msg_id, self.producer, self.producer_seq,
                       order_key, self.payload, self.origin)

    @staticmethod
    def make(producer: str, producer_seq: int, order_key: Optional[str],
             payload: str) -> "Message":
        key = order_key if order_key is not None else producer
        digest = hashlib.sha256(
            f"{producer}:{producer_seq}:{key}:{payload}".encode("utf-8")
        ).hexdigest()[:20]
        return Message(f"m-{digest}", producer, producer_seq, key, payload)


# --------------------------------------------------------------------------
# Effect ledger and sink
# --------------------------------------------------------------------------

class EffectLedger:
    """The authoritative record of which logical effects reached the sink.

    This is written in the same step as the sink write. It answers the only
    question that matters for "was it really processed": is the effect present,
    and how many times did we apply it.
    """

    def __init__(self) -> None:
        self._applied: Dict[Tuple[str, int], Message] = {}
        self._order: List[Message] = []
        self.applied_count = 0
        self.duplicates_suppressed = 0
        self.conflicts = 0
        # How many times an effect was actually committed per logical event.
        # A correct run has every value == 1; >1 is a double-apply bug.
        self.commits: Dict[Tuple[str, int], int] = {}
        # Writes the reservation/dedup layer refused because the effect (or a
        # reservation) already existed. Preventions, not applications.
        self.duplicates_prevented: Dict[Tuple[str, int], int] = {}
        # Apply calls whose write never committed (outage / crash before
        # commit). Not effects, and must not be counted as one.
        self.attempts_uncommitted: Dict[Tuple[str, int], int] = {}

    def note_uncommitted(self, message: Message) -> None:
        logical = message.logical()
        self.attempts_uncommitted[logical] = \
            self.attempts_uncommitted.get(logical, 0) + 1

    def has(self, logical: Tuple[str, int]) -> bool:
        return logical in self._applied

    def contains(self, message: Message) -> bool:
        existing = self._applied.get(message.logical())
        return existing is not None and existing.content_hash() == message.content_hash()

    def apply(self, message: Message) -> bool:
        """Apply exactly once. True iff this call created the effect."""
        logical = message.logical()
        if logical in self._applied:
            self.duplicates_suppressed += 1
            if not self.contains(message):
                # Same logical id, different content: a corrupt/buggy producer.
                self.conflicts += 1
            return False
        self._applied[logical] = message
        self._order.append(message)
        self.commits[logical] = self.commits.get(logical, 0) + 1
        self.applied_count += 1
        return True

    def apply_unchecked(self, message: Message) -> bool:
        """Append an effect with no idempotency check.

        Test-only. Models a sink that has no idempotency key, so a naive replay
        with a fresh delivery id really does apply a second effect. Production
        code never calls this; it exists so tests can prove the verifier
        catches double application rather than trusting it.
        """
        logical = message.logical()
        self._order.append(message)
        self.commits[logical] = self.commits.get(logical, 0) + 1
        self.applied_count += 1
        return True

    def note_duplicate_prevented(self, message: Message) -> None:
        logical = message.logical()
        self.duplicates_prevented[logical] = \
            self.duplicates_prevented.get(logical, 0) + 1

    def messages(self) -> List[Message]:
        return list(self._order)

    def __len__(self) -> int:
        return len(self._applied)


class Sink:
    """Business-facing side-effect store with an append-only effect log.

    ``reservations`` models a transactional outbox: a producer may reserve the
    dedup key *before* the write. A producer retry that finds the reservation
    present must not write; it either learns the committed outcome or marks the
    reservation orphaned (effect unknown) instead of double-applying.
    """

    def __init__(self) -> None:
        self.ledger = EffectLedger()
        self.compensations: List[dict] = []
        self.reservations: Dict[Tuple[str, int], str] = {}

    def write_unchecked(self, message: Message) -> bool:
        """Test-only unchecked write, see ``EffectLedger.apply_unchecked``."""
        return self.ledger.apply_unchecked(message)

    def reserve(self, message: Message) -> bool:
        """Claim the dedup key. False if already reserved or committed."""
        logical = message.logical()
        if self.ledger.has(logical) or logical in self.reservations:
            return False
        self.reservations[logical] = "reserved"
        return True

    def orphaned(self) -> List[Tuple[str, int]]:
        return [k for k, v in self.reservations.items()
                if v == "orphaned" and not self.ledger.has(k)]

    def write(self, message: Message) -> bool:
        return self.ledger.apply(message)

    def write_attempt(self, message: Message) -> Optional[str]:
        """Reserve-and-write in one step. Returns a write outcome.

        ``committed``  | ``duplicate`` (effect already present)
        ``orphan``     (reservation exists, effect unknown: do not write)
        ``denied``     (someone else holds the reservation)
        """
        logical = message.logical()
        if self.ledger.has(logical):
            self.ledger.note_duplicate_prevented(message)
            return "duplicate"
        if logical in self.reservations:
            if self.reservations[logical] == "orphaned":
                return "orphan"
            return "denied"
        self.reservations[logical] = "reserved"
        return "committed"

    def compensate(self, message: Message, reason: str) -> None:
        self.compensations.append({
            "logical": message.logical(),
            "order_key": message.order_key,
            "payload": message.payload,
            "reason": reason,
        })

    def order_violations(self) -> List[Tuple[Message, Message]]:
        """Adjacent effects applied out of producer order within each origin.

        Grouping is by the *origin* key, so a recovery lane that replays an
        old seq after newer live work is caught here even though the lane's
        routing key is derived.
        """
        by_key: Dict[str, List[Message]] = {}
        for msg in self.ledger.messages():
            by_key.setdefault(msg.origin, []).append(msg)
        violations: List[Tuple[Message, Message]] = []
        for msgs in by_key.values():
            for prev, nxt in zip(msgs, msgs[1:]):
                if nxt.producer_seq < prev.producer_seq:
                    violations.append((prev, nxt))
        return violations


# --------------------------------------------------------------------------
# Consumer-side delivery bookkeeping (the replayable receiver)
# --------------------------------------------------------------------------

class ConsumerInbox:
    """Durable delivery receipts and per-lane checkpoints held by the consumer.

    A delivery is marked done only *after* its effect was written. Pending means
    "we saw it, we have not confirmed the effect" -- a crash turns it into a
    re-delivery, never into a lost message.
    """

    PENDING = "pending"
    DONE = "done"

    def __init__(self) -> None:
        self._receipts: Dict[str, str] = {}
        # (order_key, epoch) -> highest producer_seq fully processed
        self._checkpoints: Dict[Tuple[str, int], int] = {}
        self.acks = 0
        self.nacks = 0

    def note_receive(self, msg_id: str) -> None:
        if self._receipts.get(msg_id) != self.DONE:
            self._receipts[msg_id] = self.PENDING

    def status(self, msg_id: str) -> Optional[str]:
        return self._receipts.get(msg_id)

    def pending(self) -> List[str]:
        return [mid for mid, st in self._receipts.items() if st == self.PENDING]

    def complete(self, message: Message, epoch: int) -> None:
        self._receipts[message.msg_id] = self.DONE
        self.acks += 1
        self.advance_checkpoint(message.order_key, message.producer_seq, epoch)

    def advance_checkpoint(self, order_key: str, seq: int, epoch: int) -> None:
        ck = (order_key, epoch)
        prev = self._checkpoints.get(ck)
        if prev is None or seq > prev:
            self._checkpoints[ck] = seq

    def checkpoint(self, order_key: str, epoch: int) -> Optional[int]:
        return self._checkpoints.get((order_key, epoch))


# --------------------------------------------------------------------------
# Dead letter queue: one entry per logical message, with attempt history
# --------------------------------------------------------------------------

@dataclass
class DeadLetterEntry:
    entry_id: int
    message: Message
    attempts: List[dict] = field(default_factory=list)
    resolved_by: Optional[str] = None

    @property
    def logical(self) -> Tuple[str, int]:
        return self.message.logical()

    @property
    def order_key(self) -> str:
        return self.message.order_key

    @property
    def producer_seq(self) -> int:
        return self.message.producer_seq


class DeadLetterQueue:
    """Holds messages that exhausted delivery. Deduplicated by logical key.

    The original ``order_key`` is preserved forever, but replay never writes
    straight back onto it: see ``recovery.py``.
    """

    def __init__(self) -> None:
        self._entries: Dict[Tuple[str, int], DeadLetterEntry] = {}
        self._ids = itertools.count(1)
        self.total_deposits = 0
        self.duplicate_deposits = 0

    def deposit(self, message: Message, reason: str, epoch: int) -> DeadLetterEntry:
        self.total_deposits += 1
        logical = message.logical()
        entry = self._entries.get(logical)
        if entry is not None:
            self.duplicate_deposits += 1
            entry.attempts.append({"epoch": epoch, "reason": reason})
            # A duplicate deposit may carry a damaged copy, but it must never
            # erase a good copy or change which delivery the DLQ points at.
            return entry
        entry = DeadLetterEntry(
            entry_id=next(self._ids),
            message=message,
            attempts=[{"epoch": epoch, "reason": reason}],
        )
        self._entries[logical] = entry
        return entry

    def entries(self) -> List[DeadLetterEntry]:
        return sorted(self._entries.values(), key=lambda e: e.entry_id)

    def by_key(self, order_key: str) -> List[DeadLetterEntry]:
        return [e for e in self.entries() if e.order_key == order_key]

    def unresolved(self) -> List[DeadLetterEntry]:
        return [e for e in self.entries() if e.resolved_by is None]

    def get(self, logical: Tuple[str, int]) -> Optional[DeadLetterEntry]:
        return self._entries.get(logical)

    def resolve(self, logical: Tuple[str, int], request_id: str) -> None:
        entry = self._entries.get(logical)
        if entry is not None:
            entry.resolved_by = request_id

    def __len__(self) -> int:
        return len(self._entries)


# --------------------------------------------------------------------------
# Live traffic that must not overtake a frozen key
# --------------------------------------------------------------------------

class ParkedTraffic:
    """Messages produced on an affected key while a block recovery runs.

    In the block strategy the key is frozen: the producer's next messages are
    held here, in seq order, and reapplied only after the gap is filled and
    the key is thawed. In the compensate strategy this stays empty.
    """

    def __init__(self) -> None:
        self._by_key: Dict[str, List[Message]] = {}

    def park(self, message: Message) -> None:
        self._by_key.setdefault(message.order_key, []).append(message)

    def parked_for(self, key: str) -> List[Message]:
        return list(self._by_key.get(key, []))

    def thaw(self, key: str) -> List[Message]:
        msgs = sorted(self._by_key.pop(key, []), key=lambda m: m.producer_seq)
        return msgs

    def all(self) -> List[Message]:
        return [m for msgs in self._by_key.values() for m in msgs]

    def total(self) -> int:
        return sum(len(v) for v in self._by_key.values())
