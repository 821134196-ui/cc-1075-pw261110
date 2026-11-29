"""Legacy client tests and end-to-end chaos convergence."""

import unittest

from proto.framing import decode_frame, parse_data
from tests.harness import make_pair, reconnect_pair, settle


def frag_index(raw):
    frame, _ = decode_frame(raw)
    return parse_data(frame)[2]


class LegacyClientTests(unittest.TestCase):
    def test_legacy_client_never_upgrades(self):
        alice, bob, _ = make_pair(a_upgrade=False)
        self.assertFalse(alice.upgraded)
        self.assertFalse(bob.upgraded)

    def test_legacy_client_reads_its_stream_normally(self):
        alice, bob, _ = make_pair(a_upgrade=False)
        payload = b"legacy-payload" * 8
        sid = bob.open_stream(payload)
        settle(alice, bob)
        self.assertEqual(alice.take_completed(), [(sid, 0, payload)])

    def test_legacy_mode_uses_generation_zero_on_the_wire(self):
        alice, bob, link = make_pair(a_upgrade=False)
        bob.open_stream(b"wire-check")
        for raw in link.b_to_a.queued():
            frame, _ = decode_frame(raw)
            _, gen, _, _, _ = parse_data(frame)
            self.assertEqual(gen, 0)

    def test_legacy_mode_never_recycles_stream_ids(self):
        alice, bob, _ = make_pair(a_upgrade=False)
        s1 = bob.open_stream(b"one")
        settle(alice, bob)
        bob.close_stream(s1)
        settle(alice, bob)
        s2 = bob.open_stream(b"two")
        self.assertNotEqual(s1, s2)
        self.assertEqual(list(bob._free_sids), [])
        settle(alice, bob)
        delivered = dict(((s, g), d) for s, g, d in alice.take_completed())
        self.assertEqual(delivered[(s2, 0)], b"two")

    def test_legacy_reconnect_keeps_working_without_resume(self):
        alice, bob, _ = make_pair(a_upgrade=False)
        reconnect_pair(alice, bob)
        self.assertFalse(alice.upgraded or bob.upgraded)
        sid = bob.open_stream(b"still-legacy")
        settle(alice, bob)
        self.assertEqual(alice.take_completed(), [(sid, 0, b"still-legacy")])


class ChaosTests(unittest.TestCase):
    def test_traffic_converges_under_loss_duplicates_and_reconnects(self):
        alice, bob, _ = make_pair(
            loss=0.15, duplicate=0.08, reorder=0.05, seed=2026
        )
        expected = {}
        for i in range(5):
            payload = bytes([65 + i]) * 140
            sid = bob.open_stream(payload)
            expected[sid] = payload
            settle(alice, bob)

        for r in range(2):
            reconnect_pair(alice, bob, loss=0.12, seed=500 + r)
            sid = bob.open_stream(b"Z" * 140)
            expected[sid] = b"Z" * 140
            settle(alice, bob)

        for sid in list(bob.out_streams):
            bob.close_stream(sid)
        for _ in range(6):
            settle(alice, bob)

        delivered = {d for _, _, d in alice.take_completed()}
        for payload in expected.values():
            self.assertIn(payload, delivered)
        # No generation confusion leaked through.
        self.assertEqual(alice.stats["future"], 0)


if __name__ == "__main__":
    unittest.main()
