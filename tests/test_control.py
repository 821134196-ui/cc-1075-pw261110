"""Integration tests for the control channel: ordering and ACK verification."""

import unittest

from proto.framing import ProtocolViolation, control_frame, decode_frame
from proto.ledger import CapabilityLedger
from proto.peer import Peer
from tests.harness import make_pair, settle


class ControlChannelTests(unittest.TestCase):
    def test_reliable_messages_are_acknowledged(self):
        alice, bob, _ = make_pair()
        sid = alice.open_stream(b"hello")
        settle(alice, bob)
        # The OPEN cseq must have been acknowledged by bob.
        self.assertIn("acked", bob.stats)
        self.assertGreater(bob.stats["acked"], 0)
        # Alice's inflight table is empty once all ACKs drain.
        self.assertEqual(alice._inflight, {})

    def test_ack_for_never_used_cseq_is_bad(self):
        alice, bob, _ = make_pair(strict=False)
        bogus = control_frame(
            {"type": "ACK", "ack": 9999, "cseq": bob._next_cseq(), "from": "bob"}
        )
        alice.ctrl._back.append(bogus)
        alice.pump_control()
        self.assertEqual(alice.stats["bad_ack"], 1)

    def test_bad_ack_raises_in_strict_mode(self):
        alice, bob, _ = make_pair(strict=True)
        bogus = control_frame(
            {"type": "ACK", "ack": 4242, "cseq": bob._next_cseq(), "from": "bob"}
        )
        alice.ctrl._back.append(bogus)
        with self.assertRaises(ProtocolViolation):
            alice.pump_control()

    def test_duplicate_ack_is_counted_not_resent(self):
        alice, bob, _ = make_pair()
        alice.open_stream(b"dup-ack")
        settle(alice, bob)
        # Pick a reliable cseq whose ACK has already been consumed, then
        # deliver a second ACK referencing it under a fresh outer cseq.
        acked_cseq = min(alice._reliable_cseqs)
        self.assertNotIn(acked_cseq, alice._inflight)
        dup = control_frame(
            {"type": "ACK", "ack": acked_cseq,
             "cseq": bob._next_cseq(), "from": "bob"}
        )
        before = alice.stats["acked"]
        alice.ctrl._back.append(dup)
        alice.pump_control()
        self.assertEqual(alice.stats["acked"], before)
        self.assertEqual(alice.stats["dup_ack"], 1)

    def test_control_sequence_gap_is_violation(self):
        alice, bob, _ = make_pair(strict=True)
        skip = bob._next_cseq()  # burn a cseq; the next frame jumps past it
        payload = {"type": "STATE_REQ", "cseq": skip + 1, "from": "bob"}
        with self.assertRaises(ProtocolViolation):
            alice._handle_control(payload)

    def test_replayed_control_message_is_deduplicated(self):
        from proto.channels import new_control_pair, new_data_pair
        ca, cb = new_control_pair()
        da, db = new_data_pair()
        # Build a fresh pair without settling, so the OPEN is still queued.
        alice = Peer("alice", CapabilityLedger(None), "bob")
        bob = Peer("bob", CapabilityLedger(None), "alice")
        alice.connect(ca, da)
        bob.connect(cb, db)
        sid = alice.open_stream(b"dedup")
        raw_open = next(
            raw for raw in ca._out if decode_frame(raw)[0].type == "OPEN"
        )
        frame, _ = decode_frame(raw_open)
        settle(alice, bob)
        inboxes_before = len(bob.in_streams)
        # Replay the exact same frame: same cseq -> duplicate path.
        bob._handle_control(frame.payload)
        self.assertEqual(len(bob.in_streams), inboxes_before)
        self.assertEqual(bob.in_streams[sid].buf.generation, 0)

    def test_monotonic_cseq_survives_reconnect(self):
        alice, bob, _ = make_pair()
        cseq_before = alice._cseq_out
        from tests.harness import reconnect_pair
        reconnect_pair(alice, bob)
        self.assertGreater(alice._cseq_out, cseq_before)


if __name__ == "__main__":
    unittest.main()
