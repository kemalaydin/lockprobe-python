"""LockProbe Python SDK örnek demosu.

Kullanım:
  1) Yerel simülasyon ile örnek CSV üretmek için:
     PYTHONPATH=src python3 examples/demo.py
  2) Canlı PostgreSQL üzerinde çalıştırmak için (psycopg kuruluysa):
     POSTGRES_DSN="postgres://lockbench:lockbench@localhost:5432/lockbench?sslmode=disable" \\
       PYTHONPATH=src python3 examples/demo.py
"""

from __future__ import annotations

import os
import random
import threading
import time

from lockprobe import Config, Probe, start_pg_inspector, wrap_connection


def run_local_simulation(probe: Probe) -> None:
    """Yüksek sıcak satır çekişmesi altında örnek telemetri üretir."""
    errors_lock = threading.Lock()

    def worker(wid: int) -> None:
        rng = random.Random(time.time_ns() + wid * 997)
        for _ in range(12):
            hot = rng.random() < 0.85
            key = f"sku:{1 + rng.randrange(3)}" if hot else f"sku:{1 + rng.randrange(50)}"
            try:
                with probe.track(
                    operation="deduct_inventory",
                    mechanism="pg_for_update",
                    scenario="inventory_deduction",
                    resource_key=key,
                ) as span:
                    wait_ms = rng.randint(35, 140) if hot else rng.randint(4, 12)
                    time.sleep(wait_ms / 1000.0)
                    span.mark_lock_acquired()
                    time.sleep(rng.randint(3, 7) / 1000.0)
                    if hot and rng.random() < 0.04:
                        raise RuntimeError("ERROR: deadlock detected (SQLSTATE 40P01)")
            except RuntimeError:
                with errors_lock:
                    pass

    threads = [threading.Thread(target=worker, args=(i,)) for i in range(24)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()


def run_with_postgres(dsn: str, probe: Probe) -> None:
    """psycopg üzerinden canlı PostgreSQL'e bağlanıp kilit durumunu ve sorguları izler."""
    import psycopg  # type: ignore[import-not-found]

    with psycopg.connect(dsn) as inspect_conn:
        start_pg_inspector(probe, inspect_conn, interval_sec=0.5)

        def worker(wid: int) -> None:
            rng = random.Random(time.time_ns() + wid)
            raw_conn = psycopg.connect(dsn)
            conn = wrap_connection(probe, raw_conn, scenario="inventory_deduction")
            try:
                for _ in range(10):
                    item_id = 1 + rng.randrange(5)
                    with probe.track(
                        operation="deduct_inventory",
                        mechanism="pg_for_update",
                        scenario="inventory_deduction",
                        resource_key=f"sku:{item_id}",
                    ) as span:
                        with conn.cursor() as cur:
                            cur.execute(
                                "SELECT stock FROM benchmark.inventory WHERE item_id = %s FOR UPDATE",
                                (item_id,),
                            )
                            cur.fetchone()
                            span.mark_lock_acquired()
                            time.sleep(0.005)
                            cur.execute(
                                "UPDATE benchmark.inventory SET stock = stock - 1 "
                                "WHERE item_id = %s AND stock > 0",
                                (item_id,),
                            )
                        conn.commit()
            finally:
                raw_conn.close()

        threads = [threading.Thread(target=worker, args=(i,)) for i in range(12)]
        for t in threads:
            t.start()
        for t in threads:
            t.join()


def main() -> None:
    out_csv = "python-sdk-telemetry-sample.csv"
    probe = Probe(
        Config(
            service_name="python-stok-servisi",
            csv_path=out_csv,
            slow_lock_threshold_ms=25.0,
            flush_interval_sec=0.5,
        )
    )

    dsn = os.getenv("POSTGRES_DSN", "").strip()
    if dsn:
        run_with_postgres(dsn, probe)
    else:
        run_local_simulation(probe)

    probe.close()
    st = probe.stats()
    print(f"\nTamamlandı! CSV çıktısı: {out_csv}")
    print(
        f"Özet -> Toplam={st.total_ops}, Başarılı={st.success_ops}, Hata={st.failed_ops}, "
        f"Deadlock={st.deadlock_count}, p50={st.p50_ms:.2f}ms, p95={st.p95_ms:.2f}ms, "
        f"p99={st.p99_ms:.2f}ms, HotRow={st.hot_row_ratio * 100:.2f}%"
    )


if __name__ == "__main__":
    main()
