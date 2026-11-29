"""Shared helpers for tests and the demo: build and drive peer pairs."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Optional

from proto.channels import (
    ControlEnd,
    DataEnd,
    new_control_pair,
    new_data_pair,
)
from proto.ledger import CapabilityLedger
from proto.peer import Peer


@dataclass
class Link:
    """The two data-channel endpoints of one connection.

    ``a_to_b`` is the endpoint whose outgoing queue carries frames sent by
    alice and received by bob; tamper with it to damage alice's traffic.
    ``b_to_a`` does the symmetric job for bob's traffic.
    """

    a_to_b: DataEnd
    b_to_a: DataEnd


def make_pair(
    *,
    a_id: str = "alice",
    b_id: str = "bob",
    a_upgrade: bool = True,
    b_upgrade: bool = True,
    loss: float = 0.0,
    duplicate: float = 0.0,
    reorder: float = 0.0,
    seed: int = 0,
    ledger_a: Optional[CapabilityLedger] = None,
    ledger_b: Optional[CapabilityLedger] = None,
    strict: bool = False,
) -> tuple[Peer, Peer, Link]:
    """Create two peers connected over a fresh control/data channel pair."""
    ca, cb = new_control_pair()
    da, db = new_data_pair(
        loss=loss, duplicate=duplicate, reorder=reorder, seed=seed
    )
    alice = Peer(
        a_id, ledger_a or CapabilityLedger(None), b_id,
        supports_upgrade=a_upgrade, strict=strict,
    )
    bob = Peer(
        b_id, ledger_b or CapabilityLedger(None), a_id,
        supports_upgrade=b_upgrade, strict=strict,
    )
    alice.connect(ca, da)
    bob.connect(cb, db)
    settle(alice, bob)
    return alice, bob, Link(a_to_b=da, b_to_a=db)


def reconnect_pair(
    alice: Peer, bob: Peer, *, loss: float = 0.0, seed: int = 99
) -> Link:
    """Tear the channels down and bring the same peers back on new ones."""
    ca, cb = new_control_pair()
    da, db = new_data_pair(loss=loss, seed=seed)
    alice.reconnect(ca, da)
    bob.reconnect(cb, db)
    settle(alice, bob)
    return Link(a_to_b=da, b_to_a=db)


def settle(alice: Peer, bob: Peer, max_rounds: int = 500) -> None:
    """Pump both peers until neither channel has anything left to deliver."""
    for _ in range(max_rounds):
        a_pending = (
            alice.ctrl.pending() + alice.data.pending()
            if alice.ctrl and alice.data
            else 0
        )
        b_pending = (
            bob.ctrl.pending() + bob.data.pending()
            if bob.ctrl and bob.data
            else 0
        )
        if a_pending == 0 and b_pending == 0:
            return
        alice.pump_control()
        bob.pump_control()
        alice.pump_data()
        bob.pump_data()
    raise RuntimeError("peers did not settle within the round budget")
