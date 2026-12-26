from __future__ import annotations

import asyncio
import csv
import sqlite3
import tempfile
import time
import unittest
from pathlib import Path

from lockprobe import (
    Config,
    LockSnapshot,
    Probe,
    wrap_connection,
)
from lockprobe.pg_inspector import infer_mechanism_from_sql, inspect_pg


class _FakePGError(Exception):
    def __init__(self, msg: str, sqlstate: str) -> None:
        super().__init__(msg)
        self.sqlstate = sqlstate


class _FakePGCursor:
    def __init__(self, row: tuple[int, int, float]) -> None:
        self._row = row

    def execute(self, _query: str) -> None:
        return None

    def fetchone(self) -> tuple[int, int, float]:
        return self._row

    def __enter__(self) -> _FakePGCursor:
        return self

    def __exit__(self, *_: object) -> None:
        return None


class _FakePGConn:
    def __init__(self, row: tuple[int, int, float]) -> None:
        self._row = row

    def cursor(self) -> _FakePGCursor:
        return _FakePGCursor(self._row)


class ProbeTests(unittest.TestCase):
    def test_track_and_csv_export(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            csv_path = Path(tmpdir) / "telemetry.csv"
            probe = Probe(
                Config(
                    service_name="test-order-svc",
                    csv_path=str(csv_path),
                    slow_lock_threshold_ms=5.0,
                    flush_interval_sec=0.1,
                    disable_console_log=True,
                )
            )

            # 1) Kilit bekleme + kritik bölge ölçümü
            with probe.track(
                operation="deduct_stock",
                mechanism="pg_for_update",
                scenario="inventory_deduction",
                resource_key="sku:1",
            ) as span:
                time.sleep(0.01)
                span.mark_lock_acquired()
                time.sleep(0.005)

            # 2) Deadlock (SQLSTATE 40P01) yakalama
            with self.assertRaises(_FakePGError):
                with probe.track(
                    operation="transfer_balance",
                    mechanism="pg_for_update",
                    scenario="balance_transfer",
                    resource_key="acc:2",
                ) as span:
                    span.mark_lock_acquired()
                    raise _FakePGError("deadlock detected", "40P01")

            probe.close()

            stats = probe.stats()
            self.assertEqual(stats.total_ops, 2)
            self.assertEqual(stats.success_ops, 1)
            self.assertEqual(stats.failed_ops, 1)
            self.assertEqual(stats.deadlock_count, 1)
            self.assertGreater(stats.avg_lock_wait_ms, 0.0)

            with open(csv_path, encoding="utf-8") as f:
                rows = list(csv.reader(f))

            self.assertEqual(len(rows), 3)
            self.assertEqual(len(rows[0]), 17)
            self.assertEqual(rows[0][0], "timestamp")
            self.assertEqual(rows[1][2], "deduct_stock")
            self.assertEqual(rows[1][15], "true")
            self.assertEqual(rows[2][13], "true")
            self.assertEqual(rows[2][15], "false")
            self.assertEqual(rows[2][16], "deadlock_detected")

    def test_decorator_and_async_track(self) -> None:
        probe = Probe(Config(disable_console_log=True))

        @probe.observe(operation="reserve_seat", mechanism="pg_skip_locked", scenario="seat_reservation")
        def reserve(seat_id: str) -> str:
            return seat_id

        self.assertEqual(reserve("seat:9"), "seat:9")

        async def run_async() -> None:
            async with probe.async_track(
                operation="claim_job",
                mechanism="redis_single",
                scenario="job_claiming",
                resource_key="job:42",
            ) as span:
                await asyncio.sleep(0.005)
                span.mark_lock_acquired()

        asyncio.run(run_async())
        probe.close()

        stats = probe.stats()
        self.assertEqual(stats.total_ops, 2)
        self.assertEqual(stats.success_ops, 2)

    def test_wrap_dbapi_connection_and_pg_inspect(self) -> None:
        probe = Probe(Config(disable_console_log=True))
        raw = sqlite3.connect(":memory:")
        conn = wrap_connection(probe, raw, scenario="inventory_deduction")

        with conn.cursor() as cur:
            cur.execute("CREATE TABLE items (id INTEGER PRIMARY KEY, stock INTEGER)")
            cur.execute("INSERT INTO items (id, stock) VALUES (?, ?)", (1, 100))
            cur.execute("SELECT stock FROM items WHERE id = ?", (1,))
            row = cur.fetchone()
            self.assertEqual(row, (100,))

        snap: LockSnapshot = inspect_pg(probe, _FakePGConn((14, 3, 42.5)))
        self.assertEqual(snap.active_locks, 14)
        self.assertEqual(snap.blocked_queries, 3)
        self.assertEqual(snap.max_wait_ms, 42.5)

        self.assertEqual(
            infer_mechanism_from_sql("SELECT * FROM jobs LIMIT 1 FOR UPDATE SKIP LOCKED"),
            "pg_skip_locked",
        )
        self.assertEqual(
            infer_mechanism_from_sql("SELECT * FROM stock WHERE id=$1 FOR UPDATE NOWAIT"),
            "pg_nowait",
        )
        probe.close()
        raw.close()


if __name__ == "__main__":
    unittest.main()
