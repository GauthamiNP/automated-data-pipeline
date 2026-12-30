"""Faults to inject on purpose, so retries and recovery can be watched working."""

from collections.abc import Callable
from dataclasses import dataclass

from pipeline.errors import PermanentError, TransientError

FAULTS = ("none", "api_outage", "crash_mid_load", "schema_change")


@dataclass(frozen=True)
class Fault:
    kind: str = "none"
    station_id: int | None = None

    def __post_init__(self) -> None:
        if self.kind not in FAULTS:
            raise ValueError(f"unknown fault {self.kind!r}, expected one of {FAULTS}")

    def _hits(self, kind: str, station_id: int) -> bool:
        return self.kind == kind and station_id == self.station_id

    def before_fetch(self, station_id: int, attempt: int) -> None:
        if self._hits("api_outage", station_id) and attempt <= 2:
            raise TransientError("injected fault: HTTP 503 from the archive")
        if self._hits("schema_change", station_id):
            raise PermanentError("injected fault: columns missing: ['value']")

    def during_load(self, station_id: int, attempt: int) -> Callable[[int], None] | None:
        """Fail the first attempt a hundred rows into a file, with the delete already done."""
        if not (self._hits("crash_mid_load", station_id) and attempt == 1):
            return None

        def crash(row: int) -> None:
            if row == 100:
                raise TransientError("injected fault: connection lost while loading")

        return crash
