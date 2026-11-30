"""Per-address warm-up ("cache preheating") state for rolling deploys.

A freshly ready backend is still warming its caches.  During its warm-up
window the gateway may send it one request immediately, but repeated
selections must stay at least ``interval`` apart -- and that spacing is
shared by all concurrent requests, since selection is serialized by the
service lock.  After the window elapses the address is fully warm and takes
part in ordinary round robin.

The tracker also owns the reconciliation rule for table changes:

* an address that stays ready across an incremental event, a reshard or a
  full re-list keeps warming (its window and selection history carry over);
* an address that loses readiness drops its state, so if it later becomes
  ready again -- even while no requests are flowing -- it warms from
  scratch, because the state is rebuilt eagerly when a table commits.
"""

from __future__ import annotations

import threading
import time
from collections.abc import Callable
from dataclasses import dataclass
from typing import Any


@dataclass
class _WarmupEntry:
    """Mutable warm-up bookkeeping for one ready address."""

    ready_since: float
    last_selected_at: float | None = None


class WarmupTracker:
    """Thread-safe map of ready address -> warm-up entry.

    Time is read through an injectable ``clock`` (defaults to
    :func:`time.monotonic`) so tests can drive warm-up deterministically.
    """

    def __init__(
        self,
        warmup_seconds: float,
        interval_seconds: float,
        clock: Callable[[], float] | None = None,
    ) -> None:
        if warmup_seconds <= 0:
            raise ValueError("warmup_seconds must be positive")
        if interval_seconds <= 0:
            raise ValueError("interval_seconds must be positive")
        if interval_seconds > warmup_seconds:
            raise ValueError("interval_seconds must not exceed warmup_seconds")
        self.warmup_seconds = float(warmup_seconds)
        self.interval_seconds = float(interval_seconds)
        self._clock = clock or time.monotonic
        self._entries: dict[str, _WarmupEntry] = {}
        self._lock = threading.Lock()

    # ---------------------------------------------------------------- state

    def reconcile(self, ready_addresses: tuple[str, ...]) -> None:
        """Rebuild entries to match a freshly committed ready-address tuple.

        Continuously-ready addresses keep their entry; vanished addresses
        forget theirs; newly ready (or re-ready) addresses start a fresh
        warm-up at the current time.
        """

        now = self._clock()
        with self._lock:
            kept = {addr: self._entries[addr] for addr in ready_addresses if addr in self._entries}
            for addr in ready_addresses:
                if addr not in kept:
                    kept[addr] = _WarmupEntry(ready_since=now)
            self._entries = kept

    def reset(self) -> None:
        with self._lock:
            self._entries.clear()

    # ------------------------------------------------------------- decision

    def eligibility(self, address: str) -> tuple[bool, float]:
        """Return ``(selectable, retry_after_seconds)`` for one address."""

        now = self._clock()
        with self._lock:
            entry = self._entries.get(address)
            if entry is None:  # not ready in the current table: never pickable
                return False, float("inf")
            warming = now - entry.ready_since < self.warmup_seconds
            if not warming:
                return True, 0.0
            if entry.last_selected_at is None:
                return True, 0.0  # one immediate pick is allowed
            retry = entry.last_selected_at + self.interval_seconds - now
            if retry <= 0.0:
                return True, 0.0
            return False, retry

    def mark_selected(self, address: str) -> bool:
        """Record a selection; return whether the address is still warming."""

        now = self._clock()
        with self._lock:
            entry = self._entries.get(address)
            if entry is None:
                return False
            entry.last_selected_at = now
            return now - entry.ready_since < self.warmup_seconds

    # ---------------------------------------------------------- observability

    def view(self, ready_addresses: tuple[str, ...]) -> dict[str, dict[str, Any]]:
        """Build the per-address warm-up block for ``GET /status``."""

        now = self._clock()
        result: dict[str, dict[str, Any]] = {}
        with self._lock:
            for address in ready_addresses:
                entry = self._entries.get(address)
                if entry is None:  # pragma: no cover - reconcile keeps them in sync
                    continue
                warmup_elapsed = max(0.0, now - entry.ready_since)
                warming = warmup_elapsed < self.warmup_seconds
                warmup_remaining = max(0.0, self.warmup_seconds - warmup_elapsed)
                if warming and entry.last_selected_at is not None:
                    retry_after = max(0.0, entry.last_selected_at + self.interval_seconds - now)
                else:
                    retry_after = 0.0
                result[address] = {
                    "warming": warming,
                    "warmup_elapsed_seconds": round(warmup_elapsed, 3),
                    "warmup_remaining_seconds": round(warmup_remaining, 3),
                    "last_selected_seconds_ago": (
                        round(now - entry.last_selected_at, 3)
                        if entry.last_selected_at is not None
                        else None
                    ),
                    "selectable_now": retry_after == 0.0,
                    "retry_after_seconds": round(retry_after, 3),
                }
        return result
