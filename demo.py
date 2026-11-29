#!/usr/bin/env python3
"""End-to-end demonstration of the two-channel multiplexed transport.

Run with:  python3 -I demo.py

Scenarios, in order:
  1. ordered control channel with ACK verification;
  2. data fragment channel under loss / duplication / reordering;
  3. stream-id reuse across generations, with a stale fragment dropped;
  4. capability upgrade confirmation surviving a reconnect via single-use
     resume tokens (and the token rotating afterwards);
  5. STATE reconciliation after reconnect: held fragments kept, gaps
     re-requested;
  6. a legacy client that does not support the upgrade continuing to read
     its own stream on generation 0 without id recycling.
"""

from __future__ import annotations

import os
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from proto.framing import data_frame, decode_frame, parse_data
from tests.harness import make_pair, reconnect_pair, settle


def frag_index(raw: bytes) -> int:
    return parse_data(decode_frame(raw)[0])[2]


def heading(text: str) -> None:
    print("\n" + "=" * 72)
    print(text)
    print("=" * 72)


def main() -> int:
    # ------------------------------------------------------------------ 1
    heading("1. Control channel: ordered delivery and ACK verification")
    alice, bob, _ = make_pair()
    print(f"capability upgrade negotiated: alice={alice.upgraded} bob={bob.upgraded}")
    print(f"reliable control messages ACKed by bob: {bob.stats['acked']}")
    print("bad / duplicate ACK counters:",
          bob.stats["bad_ack"], bob.stats["dup_ack"])

    # ------------------------------------------------------------------ 2
    heading("2. Data channel: loss, duplication and reordering tolerated")
    payload = b"".join(bytes([i]) * 64 for i in range(6))
    a2, b2, l2 = make_pair(seed=11)
    s2 = a2.open_stream(payload)
    l2.a_to_b.drop_when(lambda r: frag_index(r) == 2)
    l2.a_to_b.duplicate_when(lambda r: frag_index(r) == 0)
    l2.a_to_b.reorder(1, 3)
    settle(a2, b2)
    got = b2.take_completed()
    print("payload reassembled despite faults:", got == [(s2, 0, payload)])
    print(f"duplicates dropped: {b2.stats['duplicate']}, "
          f"RREQs sent: {b2.stats['rreq_sent']}, "
          f"retransmissions: {a2.stats['retransmitted']}")

    # ------------------------------------------------------------------ 3
    heading("3. Stream-id reuse: late fragment of an old generation dropped")
    a3, b3, l3 = make_pair()
    s_old = b3.open_stream(b"generation-zero-data" * 4)
    settle(a3, b3)
    b3.close_stream(s_old)
    settle(a3, b3)
    s_new = b3.open_stream(b"generation-one-data!" * 4)
    print(f"stream id {s_old} recycled into generation "
          f"{b3.out_streams[s_new].generation}")
    # An old-generation fragment arrives interleaved with the new traffic.
    l3.b_to_a.inject(data_frame(s_new, 0, 1, b"STALE", fin=False))
    settle(a3, b3)
    delivered = a3.take_completed()
    print("new generation delivered intact:",
          (s_new, 1, b"generation-one-data!" * 4) in delivered)
    print(f"stale fragments rejected by generation check: {a3.stats['stale']}")

    # ------------------------------------------------------------------ 4
    heading("4. Upgrade confirmation crosses a reconnect (resume tokens)")
    old_token = a3.ledger.record("bob").expected_token
    reconnect_pair(a3, b3)
    rec = a3.ledger.record("bob")
    print(f"upgraded after reconnect: alice={a3.upgraded} bob={b3.upgraded}")
    print(f"old token now in seen_tokens: {old_token in rec.seen_tokens}")
    print(f"fresh token rotated in:      {rec.expected_token != old_token}")
    replay_ok = a3.ledger.verify_and_rotate("bob", old_token, "forged")
    print(f"replaying the consumed token is rejected: {not replay_ok}")

    # ------------------------------------------------------------------ 5
    heading("5. Reconnect reconciliation: keep held, re-request missing")
    a5, b5, l5 = make_pair()
    s5 = b5.open_stream(b"R" * 260)  # 5 fragments at 64 bytes
    l5.b_to_a.drop_when(lambda r: frag_index(r) in (1, 3))
    # Establish the stream (control) and drain the surviving data only, so the
    # gaps are still open when the connection is torn down.
    a5.pump_control()
    b5.pump_control()
    a5.pump_data()
    held = a5.in_streams[s5].buf.held_fragments()
    print(f"receiver held fragments after the loss: {held}")
    b5.stats["retransmitted"] = 0  # measure only what the reconnect adds
    reconnect_pair(a5, b5)
    print(f"fragments retransmitted after STATE exchange: "
          f"{b5.stats['retransmitted']} (only the 2 gaps)")
    print("stream completes:", a5.take_completed() == [(s5, 0, b"R" * 260)])

    # ------------------------------------------------------------------ 6
    heading("6. Legacy client without upgrade support")
    a6, b6, l6 = make_pair(a_upgrade=False)
    print(f"upgraded flags: legacy={a6.upgraded} server={b6.upgraded}")
    sl = b6.open_stream(b"legacy-readable-stream" * 3)
    settle(a6, b6)
    print("legacy client reads its stream:",
          a6.take_completed() == [(sl, 0, b"legacy-readable-stream" * 3)])
    b6.close_stream(sl)
    settle(a6, b6)
    sl2 = b6.open_stream(b"next-legacy-stream")
    print(f"stream ids are never recycled: {sl} -> {sl2} "
          f"(free list: {list(b6._free_sids)})")
    wire_gens = {
        parse_data(decode_frame(raw)[0])[1] for raw in l6.b_to_a.queued()
    }
    print(f"every wire frame stays on generation 0: {wire_gens == {0}}")

    print("\nAll scenarios completed successfully.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
