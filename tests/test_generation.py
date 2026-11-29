"""Integration tests for generation-scoped multiplexing over the data channel."""

import unittest

from proto.framing import data_frame, decode_frame, parse_data
from tests.harness import make_pair, settle


def frag_index(raw):
    frame, _ = decode_frame(raw)
    return parse_data(frame)[2]


class GenerationTests(unittest.TestCase):
    def test_basic_stream_delivery(self):
        alice, bob, _ = make_pair()
        payload = b"x" * 150
        sid = alice.open_stream(payload)
        settle(alice, bob)
        self.assertEqual(bob.take_completed(), [(sid, 0, payload)])

    def test_closed_stream_id_is_recycled_into_new_generation(self):
        alice, bob, _ = make_pair()
        sid1 = bob.open_stream(b"first")
        settle(alice, bob)
        bob.close_stream(sid1)
        settle(alice, bob)
        self.assertIn(sid1, bob._free_sids)

        sid2 = bob.open_stream(b"second")
        self.assertEqual(sid2, sid1)
        self.assertEqual(bob.out_streams[sid2].generation, 1)
        settle(alice, bob)
        self.assertEqual(alice.take_completed()[-1], (sid1, 1, b"second"))

    def test_late_stale_fragment_is_dropped(self):
        alice, bob, link = make_pair()
        sid = bob.open_stream(b"A" * 100)
        settle(alice, bob)
        bob.close_stream(sid)
        settle(alice, bob)

        sid2 = bob.open_stream(b"B" * 100)
        self.assertEqual(sid2, sid)
        # A fragment from the previous generation arrives in the middle of
        # the new generation's traffic.
        link.b_to_a.inject(data_frame(sid, 0, 0, b"STALE", fin=False))
        settle(alice, bob)
        delivered = alice.take_completed()
        self.assertIn((sid, 1, b"B" * 100), delivered)
        self.assertEqual(alice.stats["stale"], 1)

    def test_stale_fragment_after_recycled_stream_finalised(self):
        alice, bob, link = make_pair()
        sid = bob.open_stream(b"A" * 80)
        settle(alice, bob)
        bob.close_stream(sid)
        settle(alice, bob)
        # The inbox is gone but the graveyard must still classify this.
        link.b_to_a.inject(data_frame(sid, 0, 9, b"LATE", fin=False))
        settle(alice, bob)
        self.assertEqual(alice.stats["stale"], 1)
        self.assertEqual(alice.stats["unknown_stream"], 0)

    def test_future_generation_rejected_until_open(self):
        alice, bob, link = make_pair()
        sid = bob.open_stream(b"A" * 80)
        settle(alice, bob)
        link.b_to_a.inject(data_frame(sid, 99, 0, b"FUTURE"))
        settle(alice, bob)
        self.assertEqual(alice.stats["future"], 1)

    def test_duplicate_data_frame_deduplicated(self):
        alice, bob, link = make_pair()
        sid = bob.open_stream(b"A" * 100)
        link.b_to_a.duplicate_when(lambda r: frag_index(r) == 0)
        settle(alice, bob)
        self.assertEqual(alice.stats["duplicate"], 1)
        self.assertEqual(alice.take_completed(), [(sid, 0, b"A" * 100)])

    def test_reordered_fragments_reassemble_in_order(self):
        alice, bob, link = make_pair()
        payload = b"".join(bytes([i]) * 64 for i in range(4))
        sid = bob.open_stream(payload)
        link.b_to_a.reorder(0, 2)
        settle(alice, bob)
        self.assertEqual(alice.take_completed(), [(sid, 0, payload)])

    def test_missing_fragment_re_requested_on_fin(self):
        alice, bob, link = make_pair()
        sid = bob.open_stream(b"Q" * 200)
        link.b_to_a.drop_when(lambda r: frag_index(r) == 2)
        settle(alice, bob)
        # FIN exposes the gap; RREQ triggers one retransmission.
        self.assertEqual(alice.stats["rreq_sent"], 1)
        self.assertEqual(bob.stats["retransmitted"], 1)
        self.assertEqual(alice.take_completed(), [(sid, 0, b"Q" * 200)])

    def test_rreq_for_stale_generation_ignored(self):
        alice, bob, _ = make_pair()
        sid = bob.open_stream(b"A" * 80)
        settle(alice, bob)
        bob._send_control(
            {"type": "RREQ", "stream": sid, "gen": 999, "frags": [0]}
        )
        settle(alice, bob)
        # No retransmission for a generation the sender never had.
        self.assertEqual(bob.stats["retransmitted"], 0)

    def test_repeated_rreq_repairs_a_retransmission_that_was_also_lost(self):
        alice, bob, link = make_pair()
        sid = bob.open_stream(b"X" * 200)
        link.b_to_a.drop_when(lambda r: frag_index(r) == 2)  # original lost
        alice.pump_control()
        bob.pump_control()
        alice.pump_data()
        bob.pump_data()
        self.assertEqual(alice.in_streams[sid].buf.held_fragments(),
                         [0, 1, 3])
        # FIN exposes the gap: first RREQ + retransmission.
        alice.pump_data()
        bob.pump_control()
        # Lose that retransmission as well.
        link.b_to_a.drop_when(lambda r: frag_index(r) == 2)
        alice.pump_data()
        # Receiver re-arms and asks again; the sender must honour it.
        alice._rreq_sent.clear()
        alice._request_missing(sid, 0)
        bob.pump_control()
        alice.pump_data()
        self.assertEqual(bob.stats["retransmitted"], 2)
        self.assertEqual(alice.take_completed(),
                         [(sid, 0, b"X" * 200)])


if __name__ == "__main__":
    unittest.main()
