"""Invariant tests for dead-letter recovery.

Run: python3 -m unittest discover -s tests -v
"""

from __future__ import annotations

import unittest

from deadletter.model import Message
from deadletter.naive import NaiveReplay
from deadletter.runtime import Runtime, recover_block, recover_compensate
from deadletter.sim import Broker, BrokerConfig
from deadletter.verify import verify


def broker(seed=1, **cfg):
    return Broker(seed=seed, config=BrokerConfig(max_attempts=1, **cfg))


def dead_letter(b: Broker, rt: Runtime, producer: str, key: str,
                n: int = 1, epoch: int = 0):
    msgs = []
    for i in range(n):
        msg = b.publish(producer, f"{producer}-{i}", key)
        b.sink_down = True
        rt.consume(msg, epoch)
        b.sink_down = False
        msgs.append(msg)
    return msgs


class IdentityTests(unittest.TestCase):
    def test_logical_identity_survives_delivery_rewrite(self):
        msg = Message.make("p", 3, "k", "payload")
        retry = Message(msg.msg_id + "-retry", msg.producer, msg.producer_seq,
                        msg.order_key, msg.payload)
        self.assertEqual(msg.logical(), retry.logical())
        self.assertEqual(msg.content_hash(), retry.content_hash())

    def test_derived_lane_does_not_change_business_origin(self):
        msg = Message.make("p", 3, "k", "payload")
        lane = msg.with_order_key("k:r7")
        self.assertEqual(lane.order_key, "k:r7")
        self.assertEqual(lane.origin, "k")
        self.assertEqual(lane.logical(), msg.logical())

    def test_same_content_different_key_is_same_business_event(self):
        a = Message.make("p", 1, "k", "x")
        b = a.with_order_key("k:r2")
        self.assertEqual(a.content_hash(), b.content_hash())


class DoubleApplyTests(unittest.TestCase):
    def test_retry_loop_commits_effect_once(self):
        b = broker()
        rt = Runtime(b)
        msg = b.publish("p", "x", "k")
        b.arm_ack_loss(1)
        for _ in range(6):
            rt.consume(msg)
        self.assertEqual(b.sink.ledger.commits[msg.logical()], 1)
        self.assertEqual(b.sink.ledger.duplicates_prevented[msg.logical()], 5)

    def test_recovery_of_already_applied_is_not_counted(self):
        b = broker()
        rt = Runtime(b, freeze_on_dlq=True)
        msg = b.publish("p", "x", "k")
        b.sink_down = True
        rt.consume(msg)
        b.sink_down = False
        retry = b.publish_retry(msg)
        rt.consume(retry)
        # Live retry can't reach the frozen key; recovery does the work.
        report, _ = recover_block(b, "R1", key="k")
        rt.drain("k")
        self.assertEqual(len(report.recovered), 1)
        self.assertEqual(b.sink.ledger.commits[msg.logical()], 1)


class BlockStrategyTests(unittest.TestCase):
    def test_parked_traffic_never_overtakes_the_gap(self):
        b = broker(seed=3)
        rt = Runtime(b, freeze_on_dlq=True)
        dead = dead_letter(b, rt, "p", "k", 1)[0]
        later = [b.publish("p", f"n{i}", "k") for i in range(3)]
        for m in later:
            self.assertEqual(rt.consume(m), "parked")
        report, _ = recover_block(b, "R1", key="k")
        self.assertEqual(report.recovered, [dead.msg_id])
        rt.drain("k")
        seqs = [m.producer_seq for m in b.sink.ledger.messages()]
        self.assertEqual(seqs, [1, 2, 3, 4])
        self.assertEqual(verify(b, [report]).order_violations, [])

    def test_block_fails_closed_when_head_unknown(self):
        b = broker(seed=4, checkpoint_retention_epochs=1)
        # No freeze-on-DLQ here: the point is to set up a surviving later
        # checkpoint, which requires later traffic to actually be consumed.
        rt = Runtime(b, freeze_on_dlq=False)
        e1 = b.new_epoch()
        dead_letter(b, rt, "p", "k", 1, epoch=e1)
        # A later message is processed in a newer epoch; its checkpoint is all
        # that survives once the older epoch ages out.
        e2 = b.new_epoch()
        later = b.publish("p", "b", "k")
        rt.consume(later, e2)
        for _ in range(3):
            b.new_epoch()
        report, _ = recover_block(b, "R2", key="k")
        self.assertIn("k", b.frozen)
        self.assertEqual(report.recovered, [])
        self.assertTrue(report.blocked)
        self.assertEqual(verify(b, [report]).missing, [])

    def test_second_request_with_same_id_changes_nothing(self):
        b = broker(seed=5)
        rt = Runtime(b, freeze_on_dlq=True)
        dead_letter(b, rt, "p", "k", 1)
        r1, _ = recover_block(b, "R1", key="k")
        epoch_after = b.max_epoch
        r2, _ = recover_block(b, "R1", key="k")
        self.assertTrue(r2.duplicate_request)
        self.assertEqual(b.max_epoch, epoch_after)
        self.assertEqual(len(b.sink.ledger.messages()), len(r1.recovered))


class CompensateStrategyTests(unittest.TestCase):
    def test_live_traffic_proceeds_while_recovery_is_pending(self):
        b = broker(seed=6)
        rt = Runtime(b, freeze_on_dlq=False)
        dead = dead_letter(b, rt, "p", "k", 2)
        live = b.publish("p", "live", "k")
        self.assertEqual(rt.consume(live), "applied")
        report, _ = recover_compensate(b, "R1", key="k")
        self.assertEqual(report.recovered, [m.msg_id for m in dead])
        self.assertTrue(report.compensated)
        v = verify(b, [report])
        self.assertTrue(v.ok)
        self.assertEqual(b.sink.ledger.commits[dead[0].logical()], 1)

    def test_unknown_head_is_withheld_not_interleaved(self):
        b = broker(seed=7, checkpoint_retention_epochs=1)
        rt = Runtime(b, freeze_on_dlq=False)
        e1 = b.new_epoch()
        dead = dead_letter(b, rt, "p", "k", 2, epoch=e1)
        b.inbox.advance_checkpoint("k", 0, e1)
        for _ in range(3):
            b.new_epoch()
        report, _ = recover_compensate(b, "R1", key="k")
        self.assertEqual(report.withheld, [m.msg_id for m in dead])
        self.assertTrue(report.compensated)
        self.assertEqual(b.sink.ledger.messages(), [])


class VerifierIsHonestTests(unittest.TestCase):
    """Negative controls: the verifier must catch a bad recovery."""

    def test_naive_replay_double_apply_is_detected(self):
        b = broker(seed=8)
        rt = Runtime(b)
        msg = b.publish("p", "x", "k")
        b.arm_ack_loss(1)
        rt.consume(msg)  # effect committed, receipt lost
        # Force the entry into the DLQ as a replayed casualty.
        b.dlq.deposit(msg, "ack_lost", 0)
        NaiveReplay(b).recover("N1", b.dlq.entries())
        v = verify(b)
        self.assertEqual(v.double_applied, [msg.logical()])
        self.assertFalse(v.ok)

    def test_naive_replay_reordering_is_detected(self):
        b = broker(seed=9)
        rt = Runtime(b, freeze_on_dlq=False)
        dead = dead_letter(b, rt, "p", "k", 1)
        rt.produce_and_consume("p", "later", "k")
        NaiveReplay(b).recover("N1", b.dlq.entries())
        v = verify(b)
        self.assertTrue(v.order_violations)
        self.assertFalse(v.ok)

    def test_truncated_entry_is_quarantined_not_guessed(self):
        b = broker(seed=10)
        rt = Runtime(b)
        msg = b.publish("p", "x", "k")
        b.sink_down = True
        rt.consume(msg)
        b.sink_down = False
        # The DLQ already holds the logical event; overwrite its copy with the
        # damaged one to model corruption noticed after dead-lettering.
        b.dlq.get(msg.logical()).message = b.truncate(msg)
        report, _ = recover_block(b, "R1", key="k")
        self.assertTrue(report.unrecoverable)
        self.assertEqual(report.recovered, [])
        self.assertEqual(b.sink.ledger.messages(), [])


if __name__ == "__main__":
    unittest.main()
