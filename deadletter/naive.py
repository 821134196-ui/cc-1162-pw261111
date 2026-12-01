"""A deliberately naive recovery, kept only as the verifier's negative control.

It represents the tempting implementation the task warns about: take the old
dead letter, pop it straight back onto the original key, and trust that the
consumer will sort it out. No derived lane, no dedup probe, no order guard.

Nothing in production uses this. Tests use it to prove that ``verify`` actually
detects double application and reordering instead of rubber-stamping runs.
"""

from __future__ import annotations

from typing import List

from .model import DeadLetterEntry, Message
from .sim import Broker


class NaiveReplay:
    def __init__(self, broker: Broker) -> None:
        self.broker = broker

    def recover(self, request_id: str, entries: List[DeadLetterEntry]) -> List[Message]:
        replayed: List[Message] = []
        for entry in sorted(entries, key=lambda e: e.producer_seq):
            msg = entry.message
            # Straight back onto the live origin key, with a fresh delivery id
            # and no dedup probe: exactly the mistake being demonstrated.
            clone = Message("naive-" + msg.msg_id, msg.producer, msg.producer_seq,
                            msg.order_key, msg.payload, msg.origin)
            self.broker.sink.write_unchecked(clone)
            self.broker.dlq.resolve(msg.logical(), request_id)
            replayed.append(msg)
        return replayed
