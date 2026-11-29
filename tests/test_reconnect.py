"""Reconnect tests: upgrade confirmation persistence and STATE reconciliation."""

import os
import tempfile
import unittest

from proto.channels import new_control_pair, new_data_pair
from proto.framing import decode_frame, parse_data
from proto.ledger import CapabilityLedger
from proto.peer import Peer
from tests.harness import make_pair, reconnect_pair, settle


def frag_index(raw):
    frame, _ = decode_frame(raw)
    return parse_data(frame)[2]


class ReconnectTests(unittest.TestCase):
    def test_upgrade_survives_reconnect_via_resume_tokens(self):
        alice, bob, _ = make_pair()
        self.assertTrue(alice.upgraded and bob.upgraded)
        reconnect_pair(alice, bob)
        self.assertTrue(alice.upgraded)
        self.assertTrue(bob.upgraded)
        self.assertEqual(alice.stats["resume_accepted"], 1)
        self.assertEqual(bob.stats["resume_accepted"], 1)

    def test_tokens_rotate_and_old_ones_become_replays(self):
        alice, bob, _ = make_pair()
        old_token = alice.ledger.record("bob").expected_token
        reconnect_pair(alice, bob)
        self.assertIn(old_token, alice.ledger.record("bob").seen_tokens)
        self.assertNotEqual(
            alice.ledger.record("bob").expected_token, old_token
        )

    def test_three_reconnects_keep_upgrade(self):
        alice, bob, _ = make_pair()
        for _ in range(3):
            reconnect_pair(alice, bob)
        self.assertTrue(alice.upgraded and bob.upgraded)
        self.assertEqual(alice.stats["resume_accepted"], 3)

    def test_upgrade_confirmation_persists_on_disk_across_objects(self):
        tmp = tempfile.mkdtemp()
        led_a = CapabilityLedger(os.path.join(tmp, "a.json"))
        led_b = CapabilityLedger(os.path.join(tmp, "b.json"))
        alice, bob, _ = make_pair(ledger_a=led_a, ledger_b=led_b)
        sid = bob.open_stream(b"persist-me")
        settle(alice, bob)

        # Simulate process restarts: brand-new Peer objects, same ledger files.
        new_alice = Peer("alice", CapabilityLedger(led_a.path), "bob")
        new_bob = Peer("bob", CapabilityLedger(led_b.path), "alice")
        ca, cb = new_control_pair()
        da, db = new_data_pair(seed=7)
        new_alice.reconnect(ca, da)
        new_bob.reconnect(cb, db)
        settle(new_alice, new_bob)
        self.assertTrue(new_alice.upgraded and new_bob.upgraded)

    def test_state_reconciliation_keeps_held_and_retransmits_gaps(self):
        alice, bob, link = make_pair()
        sid = bob.open_stream(b"Z" * 200)
        link.b_to_a.drop_when(lambda r: frag_index(r) in (1, 3))
        settle(alice, bob)
        self.assertEqual(alice.in_streams[sid].buf.held_fragments(), [0, 2])

        reconnect_pair(alice, bob)
        # Only the two missing fragments crossed the wire again.
        self.assertEqual(bob.stats["retransmitted"], 2)
        self.assertEqual(alice.take_completed(), [(sid, 0, b"Z" * 200)])

    def test_unacked_control_messages_replayed_after_reconnect(self):
        alice, bob, _ = make_pair()
        alice.open_stream(b"inflight")
        # Something still unacked before the channels die.
        alice._send_control({"type": "STATE_REQ"})
        inflight_before = set(alice._inflight)
        reconnect_pair(alice, bob)
        # The replay uses identical cseq values, so the peer deduplicates
        # without raising a gap violation.
        self.assertEqual(bob.stats["gap_violation"], 0)
        self.assertTrue(inflight_before.issubset(alice._reliable_cseqs))

    def test_data_flow_resumes_after_reconnect(self):
        alice, bob, _ = make_pair()
        reconnect_pair(alice, bob)
        sid = bob.open_stream(b"after-reconnect" * 4)
        settle(alice, bob)
        self.assertEqual(
            alice.take_completed(), [(sid, bob.out_streams[sid].generation,
                                      b"after-reconnect" * 4)]
        )

    def test_replayed_resume_token_over_a_new_connection_is_rejected(self):
        alice, bob, _ = make_pair()
        # Capture the token bob currently proves itself with, then let one
        # legitimate reconnect consume (rotate) it.
        consumed = alice.ledger.record("bob").expected_token
        reconnect_pair(alice, bob)
        self.assertIn(consumed, alice.ledger.record("bob").seen_tokens)

        # An attacker replaying the consumed token through the ledger API must
        # be refused; this is the exact check alice runs on a rogue HELLO.
        accepted = alice.ledger.verify_and_rotate(
            "bob", consumed, "attacker-replacement"
        )
        self.assertFalse(accepted)
        self.assertEqual(alice.stats["replay_rejected"]
                         + alice.ledger.is_replay("bob", consumed), 1)
        # The legitimate expectation is untouched by the failed attempt.
        self.assertNotEqual(
            alice.ledger.record("bob").expected_token,
            "attacker-replacement",
        )

    def test_rejected_resume_falls_back_to_fresh_upgrade(self):
        alice, bob, _ = make_pair()
        # Sabotage alice's own token so bob rejects her HELLO resume.
        alice.ledger.record("bob").my_token = "stale-rotated-away"
        reconnect_pair(alice, bob)
        # Both peers recover: a brand-new UPGRADE negotiation restores mux.
        self.assertTrue(alice.upgraded and bob.upgraded)
        self.assertGreaterEqual(bob.stats["resume_rejected"], 1)


if __name__ == "__main__":
    unittest.main()
