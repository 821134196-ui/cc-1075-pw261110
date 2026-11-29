"""Wire framing for the two local channels.

Both channels carry the same envelope; the difference is purely the delivery
guarantee offered by the channel transport (see :mod:`proto.channels`):

* the control channel is FIFO/reliable,
* the data channel is independent per frame (loss, reordering and duplication
  are all possible).

Frames are length-prefixed JSON so a single byte stream can carry them.
Binary payloads are base64 encoded inside the JSON object.
"""

from __future__ import annotations

import base64
import json
import struct
from dataclasses import dataclass, field
from typing import Any, Dict, Optional

_MAGIC = b"MP01"  # multiplexed protocol, version 1
_HEADER = struct.Struct(">4sHI")  # magic, frame kind, payload length


@dataclass
class Frame:
    """One wire frame.

    ``kind`` is :data:`KIND_CONTROL` or :data:`KIND_DATA`.  ``payload`` for a
    data frame always carries a ``b64``-encoded ``payload``; control frames are
    plain JSON-serialisable dictionaries.
    """

    kind: int
    payload: Dict[str, Any] = field(default_factory=dict)

    # -- convenience accessors used by the peer state machine -------------
    @property
    def type(self) -> str:
        return self.payload["type"]

    def get(self, key: str, default: Any = None) -> Any:
        return self.payload.get(key, default)


KIND_CONTROL = 1
KIND_DATA = 2


def _b64_encode(data: bytes) -> str:
    return base64.b64encode(data).decode("ascii")


def _b64_decode(text: str) -> bytes:
    return base64.b64decode(text.encode("ascii"))


def encode_frame(kind: int, payload: Dict[str, Any]) -> bytes:
    body = json.dumps(payload, separators=(",", ":"), sort_keys=True).encode("utf-8")
    return _HEADER.pack(_MAGIC, kind, len(body)) + body


def decode_frame(buf: bytes) -> tuple[Optional[Frame], bytes]:
    """Decode one frame from ``buf``.

    Returns ``(frame, remaining)``.  When ``buf`` does not yet contain a whole
    frame, ``frame`` is ``None`` and ``remaining`` is the untouched buffer.
    """
    if len(buf) < _HEADER.size:
        return None, buf
    magic, kind, length = _HEADER.unpack_from(buf)
    if magic != _MAGIC:
        raise ProtocolViolation(f"bad frame magic: {magic!r}")
    if kind not in (KIND_CONTROL, KIND_DATA):
        raise ProtocolViolation(f"unknown frame kind: {kind}")
    end = _HEADER.size + length
    if len(buf) < end:
        return None, buf
    body = buf[_HEADER.size:end]
    payload = json.loads(body.decode("utf-8"))
    if not isinstance(payload, dict):
        raise ProtocolViolation("frame payload must be a JSON object")
    return Frame(kind=kind, payload=payload), buf[end:]


# --------------------------------------------------------------------------
# Typed constructors / destructors
# --------------------------------------------------------------------------


def control_frame(message: Dict[str, Any]) -> bytes:
    return encode_frame(KIND_CONTROL, message)


def data_frame(
    stream_id: int,
    generation: int,
    fragment: int,
    payload: bytes,
    fin: bool = False,
) -> bytes:
    return encode_frame(
        KIND_DATA,
        {
            "stream": stream_id,
            "gen": generation,
            "frag": fragment,
            "fin": bool(fin),
            "b64": _b64_encode(payload),
        },
    )


def parse_data(frame: Frame) -> tuple[int, int, int, bytes, bool]:
    try:
        return (
            int(frame.payload["stream"]),
            int(frame.payload["gen"]),
            int(frame.payload["frag"]),
            _b64_decode(frame.payload["b64"]),
            bool(frame.payload.get("fin", False)),
        )
    except (KeyError, TypeError, ValueError) as exc:
        raise ProtocolViolation(f"malformed data frame: {exc}") from exc


class ProtocolViolation(Exception):
    """Raised when a peer violates the framing/state-machine rules."""
