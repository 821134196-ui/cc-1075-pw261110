# Two-Channel Multiplexed Transport

A deterministic, in-process implementation of a multiplexed stream transport
running over two local channels with different delivery guarantees. It
implements receiver-side verification of control acknowledgements and data
generations, a capability upgrade whose confirmation survives a reconnect,
reconciliation of retained vs. re-requested fragments, and a legacy mode for
clients that do not support the upgrade.

## The two channels

| Channel | Module | Guarantees | Carries |
| --- | --- | --- | --- |
| Control | `proto/channels.py::ControlEnd` | reliable, strictly ordered (FIFO) | handshake, OPEN/CLOSE, ACK, RREQ, STATE |
| Data | `proto/channels.py::DataEnd` | independent datagrams: loss, duplication and reordering are all possible | stream fragments `(stream, gen, frag)` |

Frames (`proto/framing.py`) are length-prefixed JSON; binary fragment payloads
are base64 encoded. The data endpoint exposes deterministic tampering helpers
(`drop_when`, `duplicate_when`, `reorder`, `inject`) so every failure mode is
reproducible in tests.

## How each requirement is met

### 1. Control acknowledgement verification

Every reliable control message gets a monotonic `cseq` (process-wide, including
across reconnects) and is answered by an `ACK`. `Peer._handle_control` /
`_verify_ack` enforce:

* **ordering** — a `cseq` other than exactly `last + 1` is a gap violation;
* **duplicates** — an already-seen `cseq` (the reconnect replay path) is
  re-acknowledged but its handler never runs twice;
* **ACK validity** — an ACK referencing an in-flight message clears it;
  referencing an already-cleared reliable `cseq` is a duplicate ACK, and a
  `cseq` that never named a reliable message is a bad ACK.

In `strict=True` these raise `ProtocolViolation`; otherwise they are counted in
`Peer.stats`.

### 2. Data generation verification

After the upgrade a stream id is reusable, so every data frame carries
`(stream, generation, fragment)`. `StreamBuffer.accept`
(`proto/reassembly.py`) returns one of four verdicts:

* `accepted` — stored; the stream completes once FIN and a contiguous
  `0..fin` range are present;
* `stale` — fragment from an older generation of a recycled stream id,
  **dropped**. A per-id "graveyard" (`_closed_generation`) means late fragments
  arriving after the inbox was finalised are still classified as stale rather
  than as an unknown stream;
* `future` — newer generation than the receiver has been OPENed into,
  rejected until a fresh OPEN re-synchronises it;
* `duplicate` — same `(gen, frag)` already held, dropped.

### 3. Upgrade confirmation across a reconnect

`CapabilityLedger` (`proto/ledger.py`) persists each peer relationship to a
JSON file atomically. Tokens have two roles:

* `my_token` — what this side presents in its next `HELLO`;
* `expected_token` — what this side requires the remote to present.

On reconnect each side presents its token plus a freshly minted replacement
(`next_token`). `verify_and_rotate` accepts a token only if it equals the
current expectation and is not in `seen_tokens`; it then consumes it (moves it
to `seen_tokens`) and rotates the expectation to the replacement. Therefore:

* the upgrade confirmation crosses the reconnect without renegotiating;
* every token is **single-use** — replaying a consumed token fails and is
  counted as a replay;
* a rejected resume clears the ledger and falls back to a fresh
  UPGRADE/UPGRADE_ACK negotiation.

The remote token is verified exactly once, when its `HELLO` arrives; `HELLO_ACK`
only carries the verdict on the initiator's token, so a token is never checked
twice.

### 4. Reconnect reconciliation: keep vs. re-request

On `reconnect()` the peer replays unacknowledged reliable control messages
(with their original `cseq`, so the peer deduplicates them), re-announces open
streams, and exchanges `STATE_REQ`/`STATE`. Each STATE reports the fragment
indices it holds per stream; the sender (`_on_state`) retransmits **only** the
missing fragments. The test `test_state_reconciliation_keeps_held_and_retransmits_gaps`
shows held `[0, 2]` producing exactly two retransmissions. A per-connection
set suppresses duplicate retransmissions caused by the bidirectional exchange,
while explicit `RREQ` retransmissions are never suppressed (a retransmitted
fragment can itself be lost).

### 5. Legacy clients without upgrade support

A peer constructed with `supports_upgrade=False` (or paired with such a peer)
never enters upgraded mode:

* `_next_generation` always returns `0`, so every wire frame stays on
  generation 0;
* stream ids are allocated from a monotonically increasing counter and are
  never recycled (`_free_sids` stays empty);
* the same OPEN/data/FIN/RREQ machinery still delivers and reassembles its
  streams normally, including across reconnects, with no resume token.

## Layout

```
proto/
  framing.py      wire frame encode/decode
  channels.py     ordered ControlEnd + lossy DataEnd with tampering helpers
  reassembly.py   StreamBuffer: generation validation and gap detection
  ledger.py       persistent upgrade confirmations + single-use resume tokens
  peer.py         Peer state machine: handshake, ACK/generation checks,
                  reconnect replay and STATE reconciliation
tests/            50 unittest cases (framing, reassembly, ledger, control,
                  generation, reconnect, legacy, chaos)
demo.py           end-to-end walkthrough of all six scenarios
```

## Running

```sh
python3 -I -m unittest discover -s tests -t .   # full suite (50 tests)
python3 -I demo.py                              # scenario walkthrough
```

The `-I` flag runs Python in isolated mode so imports only resolve from the
repository, never from a planted module next to test data.
