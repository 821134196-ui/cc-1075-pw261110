"""The multiplexing peer: receiver-side verification and reconnect logic.

One :class:`Peer` owns one side of a connection.  It is deliberately written
as an explicit state machine driven by ``pump_*`` methods so every rule in the
task can be observed deterministically in tests:

* the control channel carries monotonic sequence numbers; every reliable
  control message is acknowledged and ACKs themselves are verified
  (unknown / duplicate / out-of-order);
* the data channel carries ``(stream, generation, fragment)`` triples; stale
  generations from a reused stream id are dropped and future generations are
  rejected until a fresh OPEN re-synchronises the receiver;
* capability-upgrade confirmations are persisted in a
  :class:`~proto.ledger.CapabilityLedger` and survive a reconnect through
  single-use resume tokens; replays are rejected;
* after reconnecting, STATE/STATE_REQ reconcile every stream: held fragments
  are kept and only the missing ones are re-requested/retransmitted;
* a peer whose ``supports_upgrade`` is False (or whose peer is legacy) simply
  stays on generation 0 with non-recycled stream ids and keeps reading its own
  streams exactly as before.
"""

from __future__ import annotations

from collections import deque
from dataclasses import dataclass, field
from typing import Deque, Dict, List, Optional, Set, Tuple

from .channels import ControlEnd, DataEnd
from .framing import (
    KIND_CONTROL,
    ProtocolViolation,
    control_frame,
    data_frame,
    decode_frame,
    parse_data,
)
from .ledger import CapabilityLedger, new_resume_token
from .reassembly import StreamBuffer


@dataclass
class _OutStream:
    """Sender-side record: everything needed to retransmit a stream."""

    stream_id: int
    generation: int
    payloads: Dict[int, bytes] = field(default_factory=dict)
    fin_fragment: Optional[int] = None
    closed: bool = False


@dataclass
class _Inbox:
    buf: StreamBuffer
    close_pending: bool = False


class Peer:
    def __init__(
        self,
        peer_id: str,
        ledger: CapabilityLedger,
        remote_id: str,
        supports_upgrade: bool = True,
        max_fragment: int = 64,
        strict: bool = False,
    ):
        self.id = peer_id
        self.remote_id = remote_id
        self.ledger = ledger
        self.supports_upgrade = supports_upgrade
        self.max_fragment = max_fragment
        # When strict, recoverable anomalies (bad ACK, future generation)
        # raise instead of being counted in ``stats``.
        self.strict = strict

        # Channel endpoints, attached by connect()/reconnect().
        self.ctrl: Optional[ControlEnd] = None
        self.data: Optional[DataEnd] = None

        # Negotiated capability state.
        self._upgraded = False
        self.remote_supports_upgrade = False
        self.offered_upgrade = False
        self.connected = False

        # Control sequence numbers — monotonic for the whole process,
        # including across reconnects.
        self._cseq_out = 0
        self._cseq_in = 0
        self._cseq_seen: Set[int] = set()
        self._reliable_cseqs: Set[int] = set()
        self._inflight: Dict[int, dict] = {}

        # Stream state.
        self._next_sid = 1
        self._free_sids: Deque[int] = deque()
        self._sid_generation: Dict[int, int] = {}
        self.out_streams: Dict[int, _OutStream] = {}
        self.in_streams: Dict[int, _Inbox] = {}
        # Last closed generation per recycled stream id, kept so a late
        # fragment from the old generation is recognised as stale rather than
        # as belonging to an unknown stream.
        self._closed_generation: Dict[int, int] = {}
        self._rreq_sent: Dict[Tuple[int, int], Set[int]] = {}

        # Handshake bookkeeping.
        self._hello_seen = False
        self._hello_ack_seen = False
        # The remote's resume token is verified exactly once per connection,
        # when its HELLO arrives; HELLO_ACK must not verify it a second time.
        self._remote_resume_done = False
        self._my_pending_token: Optional[str] = None
        self._my_upgrade_token: Optional[str] = None
        # Fragments already retransmitted via STATE reconciliation during the
        # current connection, keyed by (stream, generation, fragment).  Both
        # peers exchange STATE, so the same gap can be reported more than once.
        self._retransmitted_this_conn: Set[Tuple[int, int, int]] = set()

        # Outputs and diagnostics.
        self.completed: Deque[Tuple[int, int, bytes]] = deque()
        self.stats: Dict[str, int] = {
            "acked": 0,
            "dup_ack": 0,
            "bad_ack": 0,
            "gap_violation": 0,
            "stale": 0,
            "future": 0,
            "duplicate": 0,
            "unknown_stream": 0,
            "resume_accepted": 0,
            "resume_rejected": 0,
            "replay_rejected": 0,
            "rreq_sent": 0,
            "retransmitted": 0,
        }

    @property
    def upgraded(self) -> bool:
        """Whether stream-id reuse / generation multiplexing is active."""
        return self._upgraded



    # ------------------------------------------------------------------
    # Connection lifecycle
    # ------------------------------------------------------------------
    def connect(self, ctrl: ControlEnd, data: DataEnd) -> None:
        """First attachment: wire the channels and say HELLO."""
        self.ctrl = ctrl
        self.data = data
        self.connected = True
        self._send_hello()

    def reconnect(self, ctrl: ControlEnd, data: DataEnd) -> None:
        """Attach fresh channels after the previous connection died.

        The control/datagram guarantees restart from scratch, so every
        unacknowledged reliable control message is replayed (the peer
        deduplicates by control sequence), active streams are re-announced,
        and a STATE_REQ forces fragment reconciliation in both directions.
        """
        self.ctrl = ctrl
        self.data = data
        self.connected = True
        self._hello_ack_seen = False
        self._hello_seen = False
        self._remote_resume_done = False
        self._retransmitted_this_conn.clear()

        # Replay unacked reliable control messages with their original cseq.
        for _cseq, msg in sorted(self._inflight.items()):
            self._raw_send_control(msg)

        # Re-announce generations of streams still open on the sender side.
        for out in self.out_streams.values():
            if not out.closed:
                self._send_control(
                    {"type": "OPEN", "stream": out.stream_id, "gen": out.generation}
                )

        self._send_hello()
        self._send_control({"type": "STATE_REQ"})

    # ------------------------------------------------------------------
    # Framing helpers
    # ------------------------------------------------------------------
    def _next_cseq(self) -> int:
        self._cseq_out += 1
        return self._cseq_out

    def _raw_send_control(self, msg: dict) -> None:
        assert self.ctrl is not None
        self.ctrl.send(control_frame(msg))

    def _send_control(self, msg: dict, reliable: bool = True) -> int:
        msg.setdefault("from", self.id)
        cseq = self._next_cseq()
        msg["cseq"] = cseq
        self._raw_send_control(msg)
        if reliable and msg["type"] != "ACK":
            self._inflight[cseq] = msg
            self._reliable_cseqs.add(cseq)
        return cseq

    def _send_ack(self, acknowledged_cseq: int) -> None:
        self._send_control(
            {"type": "ACK", "ack": acknowledged_cseq}, reliable=False
        )

    def _send_data(
        self,
        sid: int,
        generation: int,
        fragment: int,
        payload: bytes,
        fin: bool = False,
    ) -> None:
        assert self.data is not None
        # Legacy peers have no generation concept; always emit 0.
        gen = generation if self._upgraded else 0
        self.data.send(data_frame(sid, gen, fragment, payload, fin))

    # ------------------------------------------------------------------
    # Control channel: ordering + ACK verification
    # ------------------------------------------------------------------
    def pump_control(self) -> None:
        assert self.ctrl is not None
        while True:
            raw = self.ctrl.recv()
            if raw is None:
                return
            frame, _ = decode_frame(raw)
            if frame.kind != KIND_CONTROL:
                raise ProtocolViolation("data frame received on control channel")
            self._handle_control(frame.payload)

    def _handle_control(self, msg: dict) -> None:
        cseq = msg.get("cseq")
        if not isinstance(cseq, int) or cseq < 1:
            raise ProtocolViolation("control message without valid cseq")

        if cseq <= self._cseq_in:
            if cseq not in self._cseq_seen:
                # Sequence number went backwards without being a known
                # duplicate — an ordering violation.
                self.stats["gap_violation"] += 1
                if self.strict:
                    raise ProtocolViolation(f"control cseq regression: {cseq}")
                return
            # Known duplicate (typically a reconnect replay).  ACKs are just
            # counted; every other message is re-acknowledged and its handler
            # is skipped so all handlers remain exactly-once.
            if msg["type"] == "ACK":
                self.stats["dup_ack"] += 1
            else:
                self._send_ack(cseq)
            return

        if cseq != self._cseq_in + 1:
            self.stats["gap_violation"] += 1
            if self.strict:
                raise ProtocolViolation(
                    f"control cseq gap: expected {self._cseq_in + 1}, got {cseq}"
                )
            return

        self._cseq_in = cseq
        self._cseq_seen.add(cseq)

        if msg["type"] == "ACK":
            self._verify_ack(msg)
            return

        # Reliable message: always acknowledge first, then dispatch.
        self._send_ack(cseq)
        self._dispatch_control(msg)

    def _verify_ack(self, msg: dict) -> None:
        ack = msg.get("ack")
        if not isinstance(ack, int) or ack < 1:
            self.stats["bad_ack"] += 1
            if self.strict:
                raise ProtocolViolation("ACK without valid reference")
            return
        if ack in self._inflight:
            del self._inflight[ack]
            self.stats["acked"] += 1
            return
        # Reference already cleared -> duplicate ACK.  A cseq we never used for
        # a reliable message -> bogus ACK.
        if ack in self._reliable_cseqs:
            self.stats["dup_ack"] += 1
        else:
            self.stats["bad_ack"] += 1
            if self.strict:
                raise ProtocolViolation(f"ACK for unknown cseq {ack}")

    def _dispatch_control(self, msg: dict) -> None:
        kind = msg["type"]
        handler = {
            "HELLO": self._on_hello,
            "HELLO_ACK": self._on_hello_ack,
            "UPGRADE": self._on_upgrade,
            "UPGRADE_ACK": self._on_upgrade_ack,
            "OPEN": self._on_open,
            "CLOSE": self._on_close,
            "RREQ": self._on_rreq,
            "STATE_REQ": self._on_state_req,
            "STATE": self._on_state,
        }.get(kind)
        if handler is None:
            raise ProtocolViolation(f"unknown control message: {kind}")
        handler(msg)

    # ------------------------------------------------------------------
    # Handshake: HELLO / HELLO_ACK with cross-reconnect resume
    # ------------------------------------------------------------------
    def _send_hello(self) -> None:
        rec = self.ledger.record(self.remote_id)
        hello: dict = {"type": "HELLO", "caps": {"mux": self.supports_upgrade}}
        if rec.upgraded and rec.my_token:
            # Present the single-use token and pre-mint its replacement.
            self._my_pending_token = new_resume_token()
            hello["resume"] = rec.my_token
            hello["next_token"] = self._my_pending_token
        self._send_control(hello)

    def _on_hello(self, msg: dict) -> None:
        if msg.get("from") != self.remote_id:
            raise ProtocolViolation("HELLO from unexpected peer id")
        self._hello_seen = True
        self.remote_supports_upgrade = bool(msg.get("caps", {}).get("mux"))
        self._process_remote_resume(msg)

        # HELLO_ACK carries only the verdict on the initiator's token — the
        # responder's own token was already presented and verified above, so
        # sending it again would violate its single-use semantics.
        rec = self.ledger.record(self.remote_id)
        ack: dict = {
            "type": "HELLO_ACK",
            "caps": {"mux": self.supports_upgrade},
            "resume_accepted": rec.upgraded,
        }
        self._send_control(ack)
        self._maybe_upgrade()

    def _on_hello_ack(self, msg: dict) -> None:
        self._hello_ack_seen = True
        self.remote_supports_upgrade = bool(msg.get("caps", {}).get("mux"))

        # Apply the remote's verdict on the token we presented.  The
        # responder's own token was already verified when its HELLO arrived;
        # tokens are single-use, so checking it again here would fail.
        if self._my_pending_token is not None:
            if msg.get("resume_accepted"):
                self.ledger.update_my_token(
                    self.remote_id, self._my_pending_token
                )
                self._upgraded = True
            else:
                # Our proof was rejected (lost/lapsed/replayed elsewhere):
                # drop the negotiated state and re-arm a fresh negotiation.
                self.ledger.clear(self.remote_id)
                self._upgraded = False
                self.offered_upgrade = False
            self._my_pending_token = None

        self._maybe_upgrade()

    def _process_remote_resume(self, msg: dict) -> None:
        """Verify a resume token presented by the remote side (once only)."""
        if self._remote_resume_done:
            return
        self._remote_resume_done = True
        presented = msg.get("resume")
        if not presented:
            return
        if self.ledger.is_replay(self.remote_id, presented):
            self.stats["replay_rejected"] += 1
        replacement = msg.get("next_token", "")
        ok = self.ledger.verify_and_rotate(
            self.remote_id, presented, replacement
        )
        if ok:
            self._upgraded = True
            self.stats["resume_accepted"] += 1
        else:
            self.stats["resume_rejected"] += 1
            self.ledger.clear(self.remote_id)
            self._upgraded = False
            # Re-arm negotiation so a fresh UPGRADE can replace the lost one.
            self.offered_upgrade = False

    # ------------------------------------------------------------------
    # Capability upgrade (only when neither side could resume)
    # ------------------------------------------------------------------
    def _maybe_upgrade(self) -> None:
        if not (
            self._hello_seen
            and self._hello_ack_seen
            and self.supports_upgrade
            and self.remote_supports_upgrade
            and not self._upgraded
            and not self.offered_upgrade
        ):
            return
        # Deterministic single initiator: the smaller peer id.
        if self.id >= self.remote_id:
            return
        self.offered_upgrade = True
        self._my_upgrade_token = new_resume_token()
        self._send_control({"type": "UPGRADE", "token": self._my_upgrade_token})

    def _on_upgrade(self, msg: dict) -> None:
        if not (self.supports_upgrade and self.remote_supports_upgrade):
            raise ProtocolViolation("UPGRADE while upgrade unsupported")
        # Their token is what we expect next reconnect; mint our own proof.
        my_token = new_resume_token()
        self.ledger.confirm_upgrade(
            self.remote_id, my_token=my_token, expected_token=msg["token"]
        )
        self._upgraded = True
        self._send_control({"type": "UPGRADE_ACK", "token": my_token})

    def _on_upgrade_ack(self, msg: dict) -> None:
        if self._my_upgrade_token is None:
            raise ProtocolViolation("unsolicited UPGRADE_ACK")
        self.ledger.confirm_upgrade(
            self.remote_id,
            my_token=self._my_upgrade_token,
            expected_token=msg["token"],
        )
        self._upgraded = True

    # ------------------------------------------------------------------
    # Stream lifecycle
    # ------------------------------------------------------------------
    def _alloc_sid(self) -> int:
        if self._upgraded and self._free_sids:
            return self._free_sids.popleft()
        sid = self._next_sid
        self._next_sid += 1
        return sid

    def _next_generation(self, sid: int) -> int:
        if not self._upgraded:
            # Legacy mode: stream ids are never reused, generation stays 0.
            return 0
        gen = self._sid_generation.get(sid, -1) + 1
        self._sid_generation[sid] = gen
        return gen

    def open_stream(self, payload: bytes) -> int:
        sid = self._alloc_sid()
        gen = self._next_generation(sid)
        out = _OutStream(stream_id=sid, generation=gen)
        self.out_streams[sid] = out
        self._send_control({"type": "OPEN", "stream": sid, "gen": gen})

        if not payload:
            out.fin_fragment = -1
            self._send_data(sid, gen, 0, b"", fin=True)
            return sid

        frag = 0
        view = memoryview(payload)
        for offset in range(0, len(payload), self.max_fragment):
            chunk = bytes(view[offset:offset + self.max_fragment])
            last = offset + self.max_fragment >= len(payload)
            out.payloads[frag] = chunk
            if last:
                out.fin_fragment = frag
            self._send_data(sid, gen, frag, chunk, fin=last)
            frag += 1
        return sid

    def close_stream(self, sid: int) -> None:
        out = self.out_streams.get(sid)
        if out is None or out.closed:
            return
        out.closed = True
        self._send_control(
            {"type": "CLOSE", "stream": sid, "gen": out.generation}
        )
        # The receiver finalises when it reads this CLOSE; on the sender side
        # the id becomes reusable immediately so upgraded peers can recycle it.
        if self._upgraded:
            self._free_sids.append(sid)

    def _on_open(self, msg: dict) -> None:
        sid = int(msg["stream"])
        gen = int(msg["gen"])
        existing = self.in_streams.get(sid)
        if existing is not None and gen == existing.buf.generation:
            # Re-announcement of the same generation after a reconnect:
            # idempotent, the receiver already has the buffer.
            return
        if existing is not None and gen < existing.buf.generation:
            raise ProtocolViolation(
                f"OPEN regressed generation on stream {sid}: {gen}"
            )
        if not self._upgraded and sid in self._closed_generation:
            raise ProtocolViolation(
                f"legacy peer reused stream id {sid}"
            )
        self._closed_generation.pop(sid, None)
        self.in_streams[sid] = _Inbox(buf=StreamBuffer(sid, gen))
        self._rreq_sent.pop((sid, gen), None)

    def _on_close(self, msg: dict) -> None:
        sid = int(msg["stream"])
        gen = int(msg["gen"])
        inbox = self.in_streams.get(sid)
        if inbox is None or inbox.buf.generation != gen:
            # Already recycled / superseded: nothing to do.
            return
        inbox.close_pending = True
        if inbox.buf.complete:
            self._finalize_close(sid)
        else:
            # Recover outstanding fragments before the id is recycled.
            self._request_missing(sid, gen)

    def _finalize_close(self, sid: int) -> None:
        inbox = self.in_streams.pop(sid, None)
        if inbox is not None and self._upgraded:
            self._closed_generation[sid] = inbox.buf.generation
            self._free_sids.append(sid)

    # ------------------------------------------------------------------
    # Data channel: generation verification + reassembly
    # ------------------------------------------------------------------
    def pump_data(self) -> None:
        assert self.data is not None
        while True:
            raw = self.data.recv()
            if raw is None:
                return
            frame, _ = decode_frame(raw)
            sid, gen, frag, payload, fin = parse_data(frame)
            inbox = self.in_streams.get(sid)
            if inbox is None:
                # Recycled stream id: anything at or below the last closed
                # generation is a late stale fragment; a higher generation
                # without OPEN is a future one.
                closed_gen = self._closed_generation.get(sid)
                if closed_gen is not None and gen <= closed_gen:
                    self.stats["stale"] += 1
                else:
                    self.stats["unknown_stream"] += 1
                continue
            verdict = inbox.buf.accept(gen, frag, payload, fin)
            if verdict == "accepted":
                pass
            else:
                # "stale": late fragment of a superseded generation — the
                # central stream-id-reuse hazard, deliberately dropped.
                # "future": generation the receiver has not been OPENed into.
                # "duplicate": same (gen, frag) already held.
                self.stats[verdict] += 1
                if self.strict and verdict == "future":
                    raise ProtocolViolation(
                        f"future generation {gen} on stream {sid}"
                    )
                continue

            # A previously requested gap has arrived; re-arm its re-request.
            asked = self._rreq_sent.get((sid, gen))
            if asked is not None:
                asked.discard(frag)

            if inbox.buf.complete and not inbox.buf.delivered:
                inbox.buf.delivered = True
                data = inbox.buf.reassemble()
                assert data is not None
                self.completed.append((sid, gen, data))
                if inbox.close_pending:
                    self._finalize_close(sid)
            elif inbox.buf.fin_received and not inbox.buf.complete:
                self._request_missing(sid, gen)

    def _request_missing(self, sid: int, gen: int) -> None:
        inbox = self.in_streams.get(sid)
        if inbox is None:
            return
        asked = self._rreq_sent.setdefault((sid, gen), set())
        missing = set(inbox.buf.missing()) - asked
        if not missing:
            return
        asked |= missing
        self.stats["rreq_sent"] += 1
        self._send_control(
            {
                "type": "RREQ",
                "stream": sid,
                "gen": gen,
                "frags": sorted(missing),
            }
        )

    def _on_rreq(self, msg: dict) -> None:
        sid = int(msg["stream"])
        gen = int(msg["gen"])
        out = self.out_streams.get(sid)
        if out is None or out.generation != gen:
            # Stale request for a superseded generation: ignore.
            self.stats["stale"] += 1
            return
        for frag in sorted(set(msg["frags"])):
            chunk = out.payloads.get(frag)
            if chunk is None:
                continue
            # An explicit RREQ means the receiver still cannot see this
            # fragment (e.g. a previous retransmission was itself lost), so
            # RREQ retransmissions are intentionally NOT deduplicated here.
            self.stats["retransmitted"] += 1
            self._send_data(
                sid, gen, frag, chunk, fin=(frag == out.fin_fragment)
            )

    # ------------------------------------------------------------------
    # Reconnect reconciliation
    # ------------------------------------------------------------------
    def _on_state_req(self, msg: dict) -> None:
        # Every STATE_REQ gets an answer: each peer's inbound buffer is its
        # own, so only the STATE it reports lets the sender fill that peer's
        # gaps.  Redundant retransmissions are suppressed in _on_state.
        streams = {}
        for sid, inbox in self.in_streams.items():
            streams[str(sid)] = {
                "gen": inbox.buf.generation,
                "held": inbox.buf.held_fragments(),
                "fin": inbox.buf.fin_received,
            }
        self._send_control({"type": "STATE", "streams": streams})

    def _on_state(self, msg: dict) -> None:
        for raw_sid, info in msg["streams"].items():
            sid = int(raw_sid)
            remote_gen = int(info["gen"])
            held = set(int(f) for f in info.get("held", ()))
            out = self.out_streams.get(sid)
            if out is None:
                continue
            if remote_gen != out.generation:
                # Remote still buffers an old generation: re-announce so it
                # drops the stale data and opens the current generation.
                self._send_control(
                    {"type": "OPEN", "stream": sid, "gen": out.generation}
                )
                continue
            # Keep what the remote holds; retransmit only the missing pieces,
            # and never the same piece twice within one connection.
            for frag in sorted(out.payloads):
                key = (sid, out.generation, frag)
                if frag not in held and key not in self._retransmitted_this_conn:
                    self._retransmitted_this_conn.add(key)
                    self.stats["retransmitted"] += 1
                    self._send_data(
                        sid,
                        out.generation,
                        frag,
                        out.payloads[frag],
                        fin=(frag == out.fin_fragment),
                    )

    # ------------------------------------------------------------------
    def take_completed(self) -> List[Tuple[int, int, bytes]]:
        out = list(self.completed)
        self.completed.clear()
        return out

    def pump_all(self, max_rounds: int = 1000) -> int:
        """Drive both channels until idle.  Returns the rounds consumed."""
        rounds = 0
        for rounds in range(1, max_rounds + 1):
            before = (
                self.ctrl.pending() if self.ctrl else 0
            ) + (self.data.pending() if self.data else 0)
            self.pump_control()
            self.pump_data()
            after = (
                self.ctrl.pending() if self.ctrl else 0
            ) + (self.data.pending() if self.data else 0)
            if before == 0 and after == 0:
                break
        return rounds
