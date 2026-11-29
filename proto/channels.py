"""The two local channels.

Both channels move opaque framed bytes; their *delivery semantics* differ:

* :class:`ControlEnd` — the ordered control channel.  Messages are delivered
  reliably and in the exact order they were sent.  Nothing is ever lost or
  reordered, so control sequence numbers only have to defend against
  retransmissions issued after a reconnect.
* :class:`DataEnd` — the fragment channel.  Every data frame is an independent
  datagram.  Delivery is normally FIFO, but frames may be dropped, duplicated
  or delayed/reordered, either by random fault injection (the chaos demo) or
  explicitly by a test through the tampering helpers.

A channel pair is purely in-memory and represents one connection generation;
after a reconnect the peers are simply attached to a freshly created pair.
"""

from __future__ import annotations

import random
from collections import deque
from typing import Callable, Deque, List, Optional


class ControlEnd:
    """One endpoint of a reliable, strictly ordered channel."""

    def __init__(self, name: str, out: Deque[bytes], back: Deque[bytes]):
        self.name = name
        self._out = out  # frames this endpoint pushes (read by the peer)
        self._back = back  # frames arriving from the peer
        self.sent = 0
        self.delivered = 0

    def send(self, raw: bytes) -> None:
        self._out.append(raw)
        self.sent += 1

    def recv(self) -> Optional[bytes]:
        if not self._back:
            return None
        frame = self._back.popleft()
        self.delivered += 1
        return frame

    def pending(self) -> int:
        return len(self._back)


def new_control_pair() -> tuple[ControlEnd, ControlEnd]:
    """Return the two ends of an ordered control channel (a_to_b, b_to_a)."""
    a_to_b: Deque[bytes] = deque()
    b_to_a: Deque[bytes] = deque()
    return ControlEnd("a", a_to_b, b_to_a), ControlEnd("b", b_to_a, a_to_b)


class DataEnd:
    """One endpoint of the fragment channel.

    Frames are independent.  Random faults use a dedicated seeded RNG so a
    scenario is reproducible; deterministic tests normally leave the random
    policy disabled and use the explicit tampering helpers instead.
    """

    def __init__(
        self,
        name: str,
        out: Deque[bytes],
        back: Deque[bytes],
        rng: random.Random,
        loss: float,
        duplicate: float,
        reorder: float,
    ):
        self.name = name
        self._out = out
        self._back = back
        self._rng = rng
        self._loss = loss
        self._duplicate = duplicate
        self._reorder = reorder
        # Frames deliberately held back to create reordering; released later.
        self.held: Deque[bytes] = deque()
        # One-shot explicit fault requested by a test/demo driver.
        self.next_fault: Optional[str] = None
        self.sent = 0
        self.delivered = 0
        self.lost = 0

    # ------------------------------------------------------------------
    def send(self, raw: bytes) -> None:
        self.sent += 1
        fault = self.next_fault
        self.next_fault = None
        if fault is None:
            roll = self._rng.random()
            if roll < self._loss:
                fault = "drop"
            elif roll < self._loss + self._duplicate:
                fault = "dup"
            elif roll < self._loss + self._duplicate + self._reorder:
                fault = "delay"

        if fault == "drop":
            self.lost += 1
            return
        if fault == "dup":
            self._out.append(raw)
            self._out.append(raw)
            return
        if fault == "delay":
            self.held.append(raw)
            return
        self._out.append(raw)

    def recv(self) -> Optional[bytes]:
        if not self._back:
            return None
        frame = self._back.popleft()
        self.delivered += 1
        return frame

    def release_held(self) -> int:
        """Deliver every frame previously held by reordering."""
        n = 0
        while self.held:
            self._out.append(self.held.popleft())
            n += 1
        return n

    def pending(self) -> int:
        return len(self._back)

    # ------------------------------------------------------------------
    # Deterministic tampering helpers (used by the test-suite and demo)
    # ------------------------------------------------------------------
    def queued(self) -> List[bytes]:
        """Snapshot of frames in flight toward this endpoint's peer."""
        return list(self._out)

    def drop_when(self, predicate: Callable[[bytes], bool]) -> int:
        # Mutate the shared deque in place: reassigning ``self._out`` would
        # break the identity with the peer endpoint's receive queue.
        removed = 0
        kept = [frame for frame in self._out if not predicate(frame)]
        removed = len(self._out) - len(kept)
        self._out.clear()
        self._out.extend(kept)
        self.lost += removed
        return removed

    def duplicate_when(self, predicate: Callable[[bytes], bool]) -> int:
        n = 0
        for frame in list(self._out):
            if predicate(frame):
                self._out.append(frame)
                n += 1
        return n

    def reorder(self, i: int, j: int) -> None:
        """Swap two queued frames by position (i < j)."""
        items = list(self._out)
        items[i], items[j] = items[j], items[i]
        self._out.clear()
        self._out.extend(items)

    def inject(self, raw: bytes) -> None:
        """Force a frame into the peer's receive queue."""
        self._out.append(raw)


def new_data_pair(
    loss: float = 0.0,
    duplicate: float = 0.0,
    reorder: float = 0.0,
    seed: int = 0,
) -> tuple[DataEnd, DataEnd]:
    """Return the two ends of a fragment channel (a_to_b, b_to_a).

    Each direction owns its own RNG derived from ``seed`` so faults in the two
    directions are independent yet reproducible.
    """
    a_to_b: Deque[bytes] = deque()
    b_to_a: Deque[bytes] = deque()
    end_a = DataEnd(
        "a", a_to_b, b_to_a, random.Random(seed + 1), loss, duplicate, reorder
    )
    end_b = DataEnd(
        "b", b_to_a, a_to_b, random.Random(seed + 2), loss, duplicate, reorder
    )
    return end_a, end_b
