"""Unit tests for the reassembly buffer's generation validation."""

import unittest

from proto.reassembly import StreamBuffer


class StreamBufferTests(unittest.TestCase):
    def test_in_order_completion(self):
        buf = StreamBuffer(1, 0)
        for i, chunk in enumerate((b"a", b"b", b"c")):
            self.assertEqual(buf.accept(0, i, chunk, fin=(i == 2)), "accepted")
        self.assertTrue(buf.complete)
        self.assertEqual(buf.reassemble(), b"abc")

    def test_out_of_order_completion(self):
        buf = StreamBuffer(1, 0)
        self.assertEqual(buf.accept(0, 2, b"c", fin=True), "accepted")
        self.assertFalse(buf.complete)
        self.assertEqual(buf.missing(), [0, 1])
        buf.accept(0, 0, b"a", fin=False)
        buf.accept(0, 1, b"b", fin=False)
        self.assertTrue(buf.complete)
        self.assertEqual(buf.reassemble(), b"abc")

    def test_duplicate_fragment_dropped(self):
        buf = StreamBuffer(1, 0)
        buf.accept(0, 0, b"a", fin=False)
        self.assertEqual(buf.accept(0, 0, b"a2", fin=False), "duplicate")
        self.assertEqual(buf.fragments[0], b"a")
        self.assertEqual(buf.duplicate_dropped, 1)

    def test_stale_generation_dropped(self):
        buf = StreamBuffer(1, 2)
        self.assertEqual(buf.accept(1, 0, b"old", fin=False), "stale")
        self.assertEqual(buf.accept(0, 4, b"older", fin=False), "stale")
        self.assertEqual(buf.stale_dropped, 2)
        self.assertEqual(buf.fragments, {})

    def test_future_generation_rejected_without_open(self):
        buf = StreamBuffer(1, 0)
        self.assertEqual(buf.accept(1, 0, b"new", fin=False), "future")
        self.assertEqual(buf.future_rejected, 1)

    def test_missing_reports_internal_gaps_before_fin(self):
        buf = StreamBuffer(1, 0)
        buf.accept(0, 0, b"a", fin=False)
        buf.accept(0, 3, b"d", fin=False)
        self.assertEqual(buf.missing(), [1, 2])

    def test_held_fragments_is_the_keep_set(self):
        buf = StreamBuffer(1, 0)
        for i in (0, 2, 4):
            buf.accept(0, i, b"x", fin=False)
        self.assertEqual(buf.held_fragments(), [0, 2, 4])


if __name__ == "__main__":
    unittest.main()
