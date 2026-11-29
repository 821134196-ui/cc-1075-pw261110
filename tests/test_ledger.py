"""Unit tests for the persistent capability ledger and resume tokens."""

import json
import os
import tempfile
import unittest

from proto.ledger import CapabilityLedger


class LedgerTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.mkdtemp()
        self.path = os.path.join(self.tmp, "ledger.json")

    def test_confirm_and_persist_across_instances(self):
        led = CapabilityLedger(self.path)
        led.confirm_upgrade("bob", my_token="mine", expected_token="theirs")
        # A brand-new ledger over the same file sees the confirmation.
        reloaded = CapabilityLedger(self.path)
        self.assertTrue(reloaded.is_upgraded("bob"))
        self.assertEqual(reloaded.local_resume_token("bob"), "mine")

    def test_single_use_token_rotation(self):
        led = CapabilityLedger(None)
        led.confirm_upgrade("bob", my_token="m", expected_token="t1")
        self.assertTrue(led.verify_and_rotate("bob", "t1", "t2"))
        self.assertEqual(led.record("bob").expected_token, "t2")
        self.assertIn("t1", led.record("bob").seen_tokens)

    def test_replay_of_consumed_token_rejected(self):
        led = CapabilityLedger(None)
        led.confirm_upgrade("bob", my_token="m", expected_token="t1")
        led.verify_and_rotate("bob", "t1", "t2")
        self.assertTrue(led.is_replay("bob", "t1"))
        self.assertFalse(led.verify_and_rotate("bob", "t1", "t3"))
        # The failed replay must not mutate the expectation.
        self.assertEqual(led.record("bob").expected_token, "t2")

    def test_unknown_token_rejected(self):
        led = CapabilityLedger(None)
        led.confirm_upgrade("bob", my_token="m", expected_token="t1")
        self.assertFalse(led.verify_and_rotate("bob", "forged", "t2"))

    def test_verify_before_upgrade_rejected(self):
        led = CapabilityLedger(None)
        self.assertFalse(led.verify_and_rotate("bob", "t1", "t2"))

    def test_atomic_write_leaves_valid_json(self):
        led = CapabilityLedger(self.path)
        led.confirm_upgrade("bob", my_token="m", expected_token="t1")
        with open(self.path, encoding="utf-8") as fh:
            json.load(fh)  # parses cleanly
        led.clear("bob")
        self.assertFalse(CapabilityLedger(self.path).is_upgraded("bob"))


if __name__ == "__main__":
    unittest.main()
