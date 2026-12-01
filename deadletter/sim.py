"""Deterministic fault-injection fabric.

A Broker is a single-threaded, seeded cluster simulator. Every non-determinism
is drawn from one PRNG and every action is appended to an event log, so any
scenario that fails can be printed and re-run with the same seed.

``deliver()`` is deliberately brutal: the sink is shared and not transactional
with the broker, it can be down on its own, and an ack can be lost *after* the
effect was written. That last case is what makes "did it really happen?"
unanswerable from the broker's bookkeeping alone.
"""

from __future__ import annotations

import random
from dataclasses import dataclass
from typing import Dict, List, Optional, Tuple

from .model import (ConsumerInbox, DeadLetterEntry, DeadLetterQueue,
                    Message, ParkedTraffic, Sink)


class Outage(Exception):
    """Sink unavailable: retry later, nothing was applied."""


class Blocked(Exception):
    """Delivery refused by policy (e.g. unsafe lane). Nothing applied."""


class Truncated(Exception):
    """Message damaged in transit: quarantine, never guess its sequence."""


@dataclass
class ProducerState:
    seq: int = 0
    published: int = 0
    retries: int = 0


@dataclass
class BrokerConfig:
    checkpoint_retention_epochs: int = 2
    max_attempts: int = 3


class Broker:
    def __init__(self, seed: int = 7, config: Optional[BrokerConfig] = None) -> None:
        self.rng = random.Random(seed)
        self.seed = seed
        self.config = config or BrokerConfig()
        self.producers: Dict[str, ProducerState] = {}
        self.dlq = DeadLetterQueue()
        self.sink = Sink()
        self.inbox = ConsumerInbox()
        self.events: List[Tuple[str, dict]] = []
        self.deliveries: List[Tuple[Message, int]] = []
        self.epochs: List[int] = [0]
        self.max_epoch = 0
        self.sink_down = False
        self.frozen: set = set()
        self.parked = ParkedTraffic()
        self._drop_ack_next = 0

    # -- introspective event log -------------------------------------------

    def log(self, kind: str, **fields) -> None:
        self.events.append((kind, fields))

    def count(self, kind: str) -> int:
        return sum(1 for k, _ in self.events if k == kind)

    # -- publishing --------------------------------------------------------

    def new_epoch(self) -> int:
        self.max_epoch += 1
        self.epochs.append(self.max_epoch)
        return self.max_epoch

    def publish(self, producer: str, payload: str,
                order_key: Optional[str] = None) -> Message:
        """Produce the next message for ``producer`` (seq auto-increments)."""
        st = self.producers.setdefault(producer, ProducerState())
        st.seq += 1
        msg = Message.make(producer, st.seq, order_key, payload)
        st.published += 1
        self.log("published", msg=msg.msg_id, producer=producer,
                 seq=st.seq, order_key=msg.order_key)
        return msg

    def publish_retry(self, message: Message, prefix: str = "retry-") -> Message:
        """An exact re-publication of the same *logical* message.

        The delivery id changes (it is a new delivery attempt); the logical
        identity (producer, seq) does not. This is the producer-retry race.
        """
        st = self.producers.setdefault(message.producer, ProducerState())
        st.seq = max(st.seq, message.producer_seq)
        st.retries += 1
        clone = Message(
            msg_id=prefix + message.msg_id,
            producer=message.producer,
            producer_seq=message.producer_seq,
            order_key=message.order_key,
            payload=message.payload,
        )
        self.log("republished", logical=message.logical(),
                 original=message.msg_id, delivery=clone.msg_id, prefix=prefix)
        return clone

    def arm_ack_loss(self, count: int = 1) -> None:
        """Lose the next ``count`` acks after their effects were written."""
        self._drop_ack_next += count

    def truncate(self, message: Message) -> Message:
        """Simulate corruption: drops the payload, keeps id and origin key."""
        return Message(message.msg_id, message.producer, message.producer_seq,
                       message.order_key, "<truncated>")

    # -- consumer ----------------------------------------------------------

    def deliver(self, message: Message, epoch: int,
                mode: str = "reserved") -> str:
        """Deliver to the consumer. Returns a delivery outcome string.

        Modes model the write/ack interleavings we must survive:

        ``reserved``  normal: reserve, write, commit ack. Re-delivery of a
                      committed logical is ``duplicate``, never a second write.
        ``lost_ack``  reserve and write, then crash before the ack/checkpoint.
                      The effect is durable, the receipt is not, so the broker
                      retries and the retry must probe, not write twice.
        ``orphan``    reserve, then crash before the write. The effect is
                      *unknown*: a retry must mark it orphaned, not apply it.

        Raises Outage/Blocked/Truncated before any reservation is made.
        """
        self.deliveries.append((message, epoch))
        self.inbox.note_receive(message.msg_id)
        self.log("delivered", msg=message.msg_id, epoch=epoch,
                 order_key=message.order_key)
        if self._drop_ack_next > 0:
            self._drop_ack_next -= 1
            mode = "lost_ack"
        try:
            if message.payload == "<truncated>":
                raise Truncated("payload truncated in transit")
            if self.sink_down:
                raise Outage("sink unavailable")
        except (Outage, Truncated) as exc:
            self.inbox.nacks += 1
            self.sink.ledger.note_uncommitted(message)
            self.log("nack", msg=message.msg_id, epoch=epoch,
                     reason=type(exc).__name__)
            raise

        outcome = self.sink.write_attempt(message)
        if outcome in ("duplicate", "denied", "orphan"):
            self.log("write_skipped", msg=message.msg_id, epoch=epoch,
                     outcome=outcome)
            if outcome == "orphan":
                # No write, no receipt: the effect is genuinely unknown.
                self.sink.reservations[message.logical()] = "orphaned"
                self.inbox.nacks += 1
                return "orphan"
            if outcome == "duplicate":
                self.inbox.complete(message, epoch)
                return "duplicate"
            return "denied"

        applied = self.sink.ledger.apply(message)
        if mode == "orphan":
            # Reserve happened, the crash swallowed the write.
            self.sink.reservations[message.logical()] = "orphaned"
            self.log("ack_lost", msg=message.msg_id, epoch=epoch, stage="pre_write")
            self.inbox.nacks += 1
            return "orphan"

        if mode == "lost_ack":
            self.log("ack_lost", msg=message.msg_id, epoch=epoch, stage="post_write")
            return "applied_lost_ack" if applied else "duplicate"

        self.log("acked", msg=message.msg_id, epoch=epoch)
        self.inbox.complete(message, epoch)
        return "applied" if applied else "duplicate"

    def try_deliver(self, message: Message, epoch: int,
                    mode: str = "reserved") -> str:
        try:
            return self.deliver(message, epoch, mode=mode)
        except (Outage, Blocked, Truncated):
            return "nack"

    # -- dead lettering ----------------------------------------------------

    def dead_letter(self, message: Message, reason: str, epoch: int) -> DeadLetterEntry:
        entry = self.dlq.deposit(message, reason, epoch)
        self.log("dead_lettered", msg=message.msg_id, epoch=epoch,
                 reason=reason, entry=entry.entry_id)
        return entry

    # -- as-of checkpoints (bounded retention) -----------------------------

    def known_epochs(self, as_of: int) -> List[int]:
        """Epochs whose checkpoint is still visible at ``as_of``.

        Retention is bounded on purpose: a checkpoint older than
        ``checkpoint_retention_epochs`` may have been compacted away. That
        bounded view is what makes the appendive strategy's head unknown.
        """
        keep = self.config.checkpoint_retention_epochs
        return [e for e in self.epochs if e <= as_of and (as_of - e) <= keep]

    def checkpoint_before(self, order_key: str, epoch: int,
                          as_of: Optional[int] = None) -> Tuple[Optional[int], bool]:
        """Highest seq checkpointed below ``epoch``, as visible at ``as_of``.

        Returns ``(seq, known)``. ``known`` is False when a lane below ``epoch``
        exists but its checkpoint aged out -- the "head is unknown" blind spot
        that the block strategy refuses to insert past.
        """
        if as_of is None:
            as_of = self.max_epoch
        visible = set(self.known_epochs(as_of))
        best: Optional[int] = None
        for e in self.epochs:
            if e >= epoch or e not in visible:
                continue
            seq = self.inbox.checkpoint(order_key, e)
            if seq is not None and (best is None or seq > best):
                best = seq
        hidden = any(
            e < epoch and e not in visible
            and self.inbox.checkpoint(order_key, e) is not None
            for e in self.epochs
        )
        if best is None and hidden:
            return None, False
        return best, True
