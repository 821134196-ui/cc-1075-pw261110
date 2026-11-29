"""Receiver-side fragment reassembly with generation validation.

After the capability upgrade a logical stream id may be reused: once a stream
finishes its id is recycled for new data belonging to a new *generation*.
Because the data channel is unordered, a fragment from an old generation can
arrive interleaved with — or even after — fragments of the current one.
Every data frame therefore carries ``(stream, gen, frag)`` and this buffer is
the gatekeeper deciding what to keep.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Dict, List, Optional


@dataclass
class StreamBuffer:
    stream_id: int
    generation: int
    # fragment index -> payload; indices are unique within a generation
    fragments: Dict[int, bytes] = field(default_factory=dict)
    fin_received: bool = False
    fin_fragment: Optional[int] = None
    complete: bool = False
    delivered: bool = False
    # diagnostics, surfaced through Peer.stats
    stale_dropped: int = 0
    future_rejected: int = 0
    duplicate_dropped: int = 0

    # ------------------------------------------------------------------
    def accept(
        self, generation: int, fragment: int, payload: bytes, fin: bool
    ) -> str:
        """Process one data frame.

        Returns one of:

        * ``"accepted"``  — stored (or completed the stream);
        * ``"duplicate"`` — same (gen, frag) already present;
        * ``"stale"``     — older generation, dropped;
        * ``"future"``    — newer generation than the buffer knows, rejected
                            (the peer must send OPEN/re-sync first).
        """
        if generation < self.generation:
            self.stale_dropped += 1
            return "stale"
        if generation > self.generation:
            self.future_rejected += 1
            return "future"

        if fragment in self.fragments:
            self.duplicate_dropped += 1
            return "duplicate"

        self.fragments[fragment] = payload
        if fin:
            self.fin_received = True
            self.fin_fragment = fragment
        if self.fin_received and self._is_contiguous():
            self.complete = True
        return "accepted"

    def _is_contiguous(self) -> bool:
        assert self.fin_fragment is not None
        return all(i in self.fragments for i in range(self.fin_fragment + 1))

    def missing(self) -> List[int]:
        """Fragment indices still needed.

        Before FIN we cannot know the stream length, so only the gaps *inside*
        the currently held range are reported.  Once FIN arrives the full
        index set 0..fin_fragment is known and the definitive gap list is
        returned.
        """
        if self.fin_received:
            assert self.fin_fragment is not None
            upper = self.fin_fragment
        elif not self.fragments:
            return []
        else:
            upper = max(self.fragments)
        return [i for i in range(upper + 1) if i not in self.fragments]

    def reassemble(self) -> Optional[bytes]:
        if not self.complete:
            return None
        return b"".join(self.fragments[i] for i in range(self.fin_fragment + 1))

    def held_fragments(self) -> List[int]:
        """Indices already retained — the 'keep' set during reconciliation."""
        return sorted(self.fragments)
