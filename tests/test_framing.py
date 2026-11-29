"""Unit tests for wire framing."""

import unittest

from proto.framing import (
    KIND_CONTROL,
    KIND_DATA,
    ProtocolViolation,
    control_frame,
    data_frame,
    decode_frame,
    encode_frame,
    parse_data,
)


class FramingTests(unittest.TestCase):
    def test_roundtrip_control(self):
        raw = control_frame({"type": "ACK", "ack": 7, "cseq": 9})
        frame, rest = decode_frame(raw)
        self.assertEqual(rest, b"")
        self.assertEqual(frame.kind, KIND_CONTROL)
        self.assertEqual(frame.type, "ACK")
        self.assertEqual(frame.get("ack"), 7)

    def test_roundtrip_data_with_binary_payload(self):
        payload = bytes(range(256))
        raw = data_frame(3, 2, 5, payload, fin=True)
        frame, rest = decode_frame(raw)
        self.assertEqual(rest, b"")
        self.assertEqual(frame.kind, KIND_DATA)
        sid, gen, frag, body, fin = parse_data(frame)
        self.assertEqual((sid, gen, frag), (3, 2, 5))
        self.assertEqual(body, payload)
        self.assertTrue(fin)

    def test_partial_buffer_waits_for_more_bytes(self):
        raw = encode_frame(KIND_CONTROL, {"type": "PING"})
        for cut in range(1, len(raw)):
            frame, remaining = decode_frame(raw[:cut])
            self.assertIsNone(frame)
            self.assertEqual(remaining, raw[:cut])

    def test_stream_of_frames_decodes_sequentially(self):
        blob = b"".join(
            [control_frame({"type": "ACK", "ack": i}) for i in range(5)]
        )
        decoded = 0
        while blob:
            frame, blob = decode_frame(blob)
            self.assertIsNotNone(frame)
            decoded += 1
        self.assertEqual(decoded, 5)

    def test_bad_magic_rejected(self):
        raw = control_frame({"x": 1})
        corrupted = b"XXXX" + raw[4:]
        with self.assertRaises(ProtocolViolation):
            decode_frame(corrupted)


if __name__ == "__main__":
    unittest.main()
