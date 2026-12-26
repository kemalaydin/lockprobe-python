from __future__ import annotations

import csv
import os
import threading
from pathlib import Path
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from .probe import TelemetryEvent

CSV_HEADERS = [
    "timestamp",
    "service_name",
    "operation",
    "mechanism",
    "scenario",
    "resource_key",
    "latency_ms",
    "lock_wait_ms",
    "exec_ms",
    "concurrency",
    "hot_row_ratio",
    "pool_utilization_pct",
    "blocked_queries",
    "deadlock",
    "retried",
    "succeeded",
    "error_kind",
]


class CSVExporter:
    """LockBench analiz motoruyla birebir uyumlu 17 sütunlu CSV dosyası yazar."""

    def __init__(self, path: str) -> None:
        self._path = Path(path)
        if self._path.parent and str(self._path.parent) != ".":
            self._path.parent.mkdir(parents=True, exist_ok=True)

        need_header = not self._path.exists() or self._path.stat().st_size == 0
        self._lock = threading.Lock()
        self._file = open(self._path, mode="a", newline="", encoding="utf-8")
        self._writer = csv.writer(self._file)
        if need_header:
            self._writer.writerow(CSV_HEADERS)
            self._file.flush()

    def write_batch(self, events: list[TelemetryEvent]) -> None:
        """Olay yığınını atomik olarak CSV dosyasına ekler ve diske yazar."""
        if not events:
            return
        with self._lock:
            for ev in events:
                self._writer.writerow(
                    [
                        ev.timestamp.strftime("%Y-%m-%dT%H:%M:%S.%fZ"),
                        ev.service_name,
                        ev.operation,
                        ev.mechanism,
                        ev.scenario,
                        ev.resource_key,
                        f"{ev.latency_ms:.2f}",
                        f"{ev.lock_wait_ms:.2f}",
                        f"{ev.exec_ms:.2f}",
                        str(ev.concurrency),
                        f"{ev.hot_row_ratio:.4f}",
                        f"{ev.pool_utilization_pct:.2f}",
                        str(ev.blocked_queries),
                        "true" if ev.deadlock else "false",
                        str(ev.retried),
                        "true" if ev.succeeded else "false",
                        ev.error_kind,
                    ]
                )
            self._file.flush()

    def close(self) -> None:
        """Tamponu boşaltıp dosya tanıtıcısını kapatır."""
        with self._lock:
            if not self._file.closed:
                self._file.flush()
                os.fsync(self._file.fileno())
                self._file.close()
