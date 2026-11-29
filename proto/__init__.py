"""Two-channel multiplexed transport with generation-scoped reassembly."""

from .channels import ControlEnd, DataEnd, new_control_pair, new_data_pair
from .framing import (
    KIND_CONTROL,
    KIND_DATA,
    Frame,
    ProtocolViolation,
    control_frame,
    data_frame,
    decode_frame,
    encode_frame,
)
from .ledger import CapabilityLedger, PeerRecord, new_resume_token
from .peer import Peer
from .reassembly import StreamBuffer

__all__ = [
    "ControlEnd",
    "DataEnd",
    "Frame",
    "CapabilityLedger",
    "Peer",
    "PeerRecord",
    "ProtocolViolation",
    "StreamBuffer",
    "KIND_CONTROL",
    "KIND_DATA",
    "control_frame",
    "data_frame",
    "decode_frame",
    "encode_frame",
    "new_control_pair",
    "new_data_pair",
    "new_resume_token",
]
