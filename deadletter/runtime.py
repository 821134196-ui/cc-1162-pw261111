"""End-to-end delivery: live consumption, dead-lettering, recovery drivers.

This is the "top half" of the system. It owns the order in which things happen
so scenarios stay realistic: producers emit, the consumer acks (or a lost ack
is simulated), failures dead-letter, and a recovery is requested by a caller --
possibly while other traffic is still in flight.

Two policies matter for the comparison:

* ``freeze_on_dlq`` (block strategy): the moment a key has an entry in the DLQ,
  the key is frozen. Live traffic for it is parked in seq order, never applied
  over the hole. Recovery backfills, then the key is thawed and parked traffic
  drains in order.

* without ``freeze_on_dlq`` (compensate strategy): live traffic keeps flowing
  on the origin key. The hole is filled later on a derived lane and the late
  application is recorded as a compensation.
"""

from __future__ import annotations

from typing import Dict, List, Optional, Tuple

from .model import DeadLetterEntry, Message
from .recovery import BlockRecovery, CompensateRecovery, Recovery
from .sim import Blocked, Broker, Outage, Truncated


class Runtime:
    def __init__(self, broker: Broker, freeze_on_dlq: bool = False) -> None:
        self.broker = broker
        self.freeze_on_dlq = freeze_on_dlq
        self.parked = broker.parked
        self._attempts: Dict[Tuple[str, int], int] = {}

    # -- live consumption --------------------------------------------------

    def consume(self, message: Message, epoch: int = 0) -> str:
        """One delivery attempt. Dead-letters after ``max_attempts`` failures."""
        logical = message.logical()

        if message.order_key in self.broker.frozen:
            self.parked.park(message)
            self.broker.log("parked", msg=message.msg_id, key=message.order_key)
            return "parked"

        attempt = self._attempts.get(logical, 0) + 1
        self._attempts[logical] = attempt
        try:
            outcome = self.broker.deliver(message, epoch)
        except (Outage, Blocked, Truncated) as exc:
            if attempt >= self.broker.config.max_attempts:
                self.broker.dead_letter(message, type(exc).__name__, epoch)
                if self.freeze_on_dlq:
                    self.broker.frozen.add(message.order_key)
                    self.broker.log("key_frozen", key=message.order_key,
                                    reason="dead_letter", epoch=epoch)
                return "dead_lettered"
            return "nacked"
        return {
            "applied": "applied",
            "applied_lost_ack": "applied",
            "duplicate": "duplicate",
            "orphan": "orphan",
            "denied": "denied",
        }.get(outcome, outcome)

    def produce_and_consume(self, producer: str, payload: str,
                            order_key: Optional[str] = None,
                            epoch: int = 0) -> Tuple[Message, str]:
        msg = self.broker.publish(producer, payload, order_key)
        return msg, self.consume(msg, epoch)

    # -- thawing parked traffic -------------------------------------------

    def drain(self, key: str, epoch: int = 0) -> List[Tuple[Message, str]]:
        """Reapply traffic parked while ``key`` was frozen, in seq order."""
        outcomes: List[Tuple[Message, str]] = []
        for msg in self.parked.thaw(key):
            outcomes.append((msg, self.consume(msg, epoch)))
        return outcomes


# --------------------------------------------------------------------------
# Recovery drivers
# --------------------------------------------------------------------------

def recover_block(broker: Broker, request_id: str,
                  entries: Optional[List[DeadLetterEntry]] = None,
                  key: Optional[str] = None) -> Tuple[object, Recovery]:
    recovery = _get_recovery(broker, BlockRecovery)
    return recovery.recover(request_id, _select(broker, entries, key)), recovery


def recover_compensate(broker: Broker, request_id: str,
                       entries: Optional[List[DeadLetterEntry]] = None,
                       key: Optional[str] = None) -> Tuple[object, Recovery]:
    recovery = _get_recovery(broker, CompensateRecovery)
    return recovery.recover(request_id, _select(broker, entries, key)), recovery


def _get_recovery(broker: Broker, cls) -> Recovery:
    cache = getattr(broker, "_recovery_cache", None)
    if cache is None:
        cache = {}
        setattr(broker, "_recovery_cache", cache)
    if cls not in cache:
        cache[cls] = cls(broker)
    return cache[cls]


def _select(broker: Broker, entries: Optional[List[DeadLetterEntry]],
            key: Optional[str]) -> List[DeadLetterEntry]:
    if entries is None:
        entries = broker.dlq.unresolved()
    if key is not None:
        entries = [e for e in entries if e.order_key == key]
    return entries
