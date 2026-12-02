"""Watcher and periodic reconciliation interface for client_sync (Section 6)."""

from __future__ import annotations

import random
import threading
import time
from typing import Callable


class ChangeWatcher:
    """Base interface for polling or OS filesystem change watchers."""

    def wait_next(self, stop_event: threading.Event) -> bool:
        raise NotImplementedError


class PollingWatcher(ChangeWatcher):
    """Jittered polling watcher with debounce support (OS-neutral fallback)."""

    def __init__(self, *, interval_seconds: float = 300.0, jitter_fraction: float = 0.2) -> None:
        self._interval = max(1.0, float(interval_seconds))
        self._jitter = max(0.0, min(0.5, float(jitter_fraction)))

    def wait_next(self, stop_event: threading.Event) -> bool:
        delta = self._interval * self._jitter
        delay = self._interval + random.uniform(-delta, delta)
        return not stop_event.wait(max(1.0, delay))
