"""Persistent record of capability-upgrade confirmations.

The upgrade negotiation itself happens over the (volatile) control channel,
but both peers must *remember* the confirmation across a reconnect.  This
ledger is that memory: a small JSON document written atomically to disk.

Tokens have two distinct roles, kept as separate fields per remote peer:

* ``my_token``       — the token **this side** presents in its next HELLO;
* ``expected_token`` — the token this side expects the **remote side** to
                       present in its HELLO;
* ``seen_tokens``    — every remote token already consumed.  Presenting a token
                       a second time is a replay and is rejected.

Each side mints its own token during UPGRADE/UPGRADE_ACK; on a successful
reconnect the presented token is consumed (moved into ``seen_tokens``) and a
fresh replacement becomes the next expectation.
"""

from __future__ import annotations

import json
import os
import secrets
import tempfile
from dataclasses import dataclass
from typing import Dict, Optional


def new_resume_token() -> str:
    return secrets.token_hex(16)


@dataclass
class PeerRecord:
    upgraded: bool = False
    my_token: Optional[str] = None
    expected_token: Optional[str] = None
    seen_tokens: tuple[str, ...] = ()

    def to_dict(self) -> dict:
        return {
            "upgraded": self.upgraded,
            "my_token": self.my_token,
            "expected_token": self.expected_token,
            "seen_tokens": list(self.seen_tokens),
        }

    @classmethod
    def from_dict(cls, data: dict) -> "PeerRecord":
        return cls(
            upgraded=bool(data.get("upgraded", False)),
            my_token=data.get("my_token"),
            expected_token=data.get("expected_token"),
            seen_tokens=tuple(data.get("seen_tokens", ())),
        )


class CapabilityLedger:
    def __init__(self, path: Optional[str]):
        # ``path=None`` gives an in-memory ledger for unit tests.
        self.path = path
        self._records: Dict[str, PeerRecord] = {}
        if path and os.path.exists(path):
            self._load()

    # ------------------------------------------------------------------
    def record(self, peer_id: str) -> PeerRecord:
        rec = self._records.get(peer_id)
        if rec is None:
            rec = PeerRecord()
            self._records[peer_id] = rec
        return rec

    def is_upgraded(self, peer_id: str) -> bool:
        return self.record(peer_id).upgraded

    def confirm_upgrade(
        self,
        peer_id: str,
        my_token: Optional[str],
        expected_token: Optional[str],
    ) -> None:
        """Persist an upgrade confirmation with the two token roles."""
        rec = self.record(peer_id)
        rec.upgraded = True
        rec.my_token = my_token
        rec.expected_token = expected_token
        rec.seen_tokens = ()
        self._save()

    def set_expected_token(self, peer_id: str, token: str) -> None:
        self.record(peer_id).expected_token = token
        self._save()

    def local_resume_token(self, peer_id: str) -> Optional[str]:
        """The token this side presents when reconnecting to ``peer_id``."""
        return self.record(peer_id).my_token

    def verify_and_rotate(
        self, peer_id: str, presented: str, replacement: str
    ) -> bool:
        """Consume a token presented by the remote and rotate the expectation.

        Returns ``False`` (and changes nothing) when the token is unknown or a
        replay of an already consumed token.  On success the old expectation is
        moved into ``seen_tokens`` and ``replacement`` is expected next time.
        """
        rec = self.record(peer_id)
        if not rec.upgraded or presented != rec.expected_token:
            return False
        if presented in rec.seen_tokens:
            return False
        rec.seen_tokens = (*rec.seen_tokens, presented)
        rec.expected_token = replacement
        self._save()
        return True

    def is_replay(self, peer_id: str, token: str) -> bool:
        return token in self.record(peer_id).seen_tokens

    def update_my_token(self, peer_id: str, token: str) -> None:
        self.record(peer_id).my_token = token
        self._save()

    def clear(self, peer_id: str) -> None:
        """Forget a peer (downgrade after a rejected/lost resume)."""
        self._records.pop(peer_id, None)
        self._save()

    # ------------------------------------------------------------------
    def _load(self) -> None:
        assert self.path is not None
        with open(self.path, "r", encoding="utf-8") as fh:
            raw = json.load(fh)
        self._records = {
            pid: PeerRecord.from_dict(data) for pid, data in raw.items()
        }

    def _save(self) -> None:
        if self.path is None:
            return
        directory = os.path.dirname(os.path.abspath(self.path))
        os.makedirs(directory, exist_ok=True)
        data = {pid: rec.to_dict() for pid, rec in self._records.items()}
        fd, tmp = tempfile.mkstemp(prefix=".ledger-", dir=directory)
        try:
            with os.fdopen(fd, "w", encoding="utf-8") as fh:
                json.dump(data, fh, indent=2, sort_keys=True)
            os.replace(tmp, self.path)
        except BaseException:
            os.unlink(tmp)
            raise
