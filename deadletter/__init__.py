"""Dead-letter recovery lab: replay-first recovery with two strategies."""

from .model import Message, DeadLetterEntry, DeadLetterQueue, Sink, ConsumerInbox
from .sim import Broker, BrokerConfig, Outage, Blocked, Truncated
from .recovery import BlockRecovery, CompensateRecovery, RecoveryReport
from .runtime import Runtime, recover_block, recover_compensate
from .verify import verify, Verification

__all__ = [
    "Message", "DeadLetterEntry", "DeadLetterQueue", "Sink", "ConsumerInbox",
    "Broker", "BrokerConfig", "Outage", "Blocked", "Truncated",
    "BlockRecovery", "CompensateRecovery", "RecoveryReport",
    "Runtime", "recover_block", "recover_compensate", "verify", "Verification",
]
