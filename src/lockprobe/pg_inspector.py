from __future__ import annotations

import threading
from datetime import datetime, timezone
from typing import Any, Callable

from .probe import LockSnapshot, OperationMeta, Probe, Span

_PG_LOCK_QUERY = """
SELECT
    (SELECT COUNT(*) FROM pg_locks WHERE pid <> pg_backend_pid()) AS active_locks,
    COUNT(*) FILTER (WHERE wait_event_type = 'Lock') AS blocked_queries,
    COALESCE(
        MAX(EXTRACT(EPOCH FROM (NOW() - state_change)) * 1000)
        FILTER (WHERE wait_event_type = 'Lock'),
        0
    ) AS max_wait_ms
FROM pg_stat_activity
WHERE datname = current_database() AND pid <> pg_backend_pid()
"""


def infer_mechanism_from_sql(sql: str) -> str:
    """SQL metninden kullanılan kilitleme stratejisini otomatik çıkarır."""
    upper = sql.upper()
    if "SKIP LOCKED" in upper:
        return "pg_skip_locked"
    if "NOWAIT" in upper:
        return "pg_nowait"
    if "FOR UPDATE" in upper:
        return "pg_for_update"
    if "PG_ADVISORY" in upper:
        return "pg_advisory"
    if "VERSION =" in upper:
        return "pg_optimistic"
    return "sql_query"


def infer_operation_from_sql(sql: str) -> str:
    """SQL ifadesinin türünü (SELECT/UPDATE/INSERT/DELETE) çıkarır."""
    trimmed = sql.lstrip().upper()
    if trimmed.startswith("SELECT"):
        return "sql_select"
    if trimmed.startswith("UPDATE"):
        return "sql_update"
    if trimmed.startswith("INSERT"):
        return "sql_insert"
    if trimmed.startswith("DELETE"):
        return "sql_delete"
    return "sql_exec"


def extract_key_hint(params: Any) -> str:
    """Sorgu parametrelerinden ilk anahtar ipucunu çıkarır."""
    if not params:
        return "query"
    try:
        if isinstance(params, dict) and params:
            first_val = next(iter(params.values()))
        elif isinstance(params, (list, tuple)) and len(params) > 0:
            first_val = params[0]
        else:
            return "query"
        if isinstance(first_val, int):
            return f"id:{first_val}"
        return str(first_val).strip().lower().replace(",", "_")[:32] or "query"
    except Exception:
        return "query"


def _extract_pool_stats(source: Any) -> tuple[int, int, float]:
    """psycopg_pool veya SQLAlchemy havuzundan bağlantı doluluğu bilgisini okur."""
    # psycopg_pool.ConnectionPool.get_stats()
    get_stats = getattr(source, "get_stats", None)
    if callable(get_stats):
        try:
            st = get_stats() or {}
            pool_size = int(st.get("pool_size", 0))
            avail = int(st.get("pool_available", 0))
            acquired = max(0, pool_size - avail)
            util = round((acquired / pool_size) * 100.0, 2) if pool_size > 0 else 0.0
            return acquired, pool_size, util
        except Exception:
            pass

    # SQLAlchemy Engine.pool
    pool = getattr(source, "pool", None)
    if pool is not None:
        try:
            checkedout = int(pool.checkedout())
            size = int(pool.size())
            util = round((checkedout / size) * 100.0, 2) if size > 0 else 0.0
            return checkedout, size, util
        except Exception:
            pass

    return 0, 0, 0.0


def inspect_pg(probe: Probe, conn_or_pool: Any) -> LockSnapshot:
    """PostgreSQL pg_locks ve pg_stat_activity tablolarını sorgulayarak anlık kilit raporu üretir."""
    acquired, max_conns, util_pct = _extract_pool_stats(conn_or_pool)

    # psycopg_pool veya SQLAlchemy Engine için bağlantı al
    if hasattr(conn_or_pool, "connection") and callable(conn_or_pool.connection):
        with conn_or_pool.connection() as conn:
            row = conn.execute(_PG_LOCK_QUERY).fetchone()
    elif hasattr(conn_or_pool, "connect") and callable(conn_or_pool.connect):
        # SQLAlchemy Engine
        from sqlalchemy import text

        with conn_or_pool.connect() as conn:
            row = conn.execute(text(_PG_LOCK_QUERY)).fetchone()
    else:
        # Standart DB-API 2.0 Connection (psycopg / psycopg2)
        with conn_or_pool.cursor() as cur:
            cur.execute(_PG_LOCK_QUERY)
            row = cur.fetchone()

    active_locks = int(row[0]) if row else 0
    blocked_queries = int(row[1]) if row else 0
    max_wait_ms = round(float(row[2]), 2) if row else 0.0

    snap = LockSnapshot(
        captured_at=datetime.now(timezone.utc),
        active_locks=active_locks,
        blocked_queries=blocked_queries,
        max_wait_ms=max_wait_ms,
        pool_acquired_conns=acquired,
        pool_max_conns=max_conns,
        pool_utilization_pct=util_pct,
    )
    probe.update_snapshot(snap)
    probe.logger.info(
        '"postgresql kilit durumu denetlendi" active_locks=%d blocked_queries=%d '
        "max_wait_ms=%.2f pool_util_pct=%.2f",
        snap.active_locks,
        snap.blocked_queries,
        snap.max_wait_ms,
        snap.pool_utilization_pct,
    )
    return snap


def start_pg_inspector(
    probe: Probe,
    conn_or_pool: Any,
    interval_sec: float = 1.0,
) -> threading.Thread:
    """Arka planda belirli aralıklarla pg_locks ve bağlantı havuzu doluluğunu denetler."""
    interval = max(0.2, interval_sec)

    def _loop() -> None:
        while not probe._stop_event.wait(interval):
            try:
                inspect_pg(probe, conn_or_pool)
            except Exception as exc:
                probe.logger.debug("pg_locks denetimi atlandı: %s", exc)

    t = threading.Thread(target=_loop, name="lockprobe-pg-inspector", daemon=True)
    t.start()
    return t


class TrackedCursor:
    """DB-API 2.0 imlecini (cursor) sararak tüm execute çağrılarını otomatik izler."""

    def __init__(self, probe: Probe, cursor: Any, scenario: str = "custom") -> None:
        self._probe = probe
        self._cursor = cursor
        self._scenario = scenario

    def execute(self, query: str, params: Any = None, *args: Any, **kwargs: Any) -> Any:
        sql_str = str(query)
        mech = infer_mechanism_from_sql(sql_str)
        op = infer_operation_from_sql(sql_str)
        span = self._probe.start_span(
            OperationMeta(
                operation=op,
                mechanism=mech,
                scenario=self._scenario,
                resource_key=extract_key_hint(params),
            )
        )
        try:
            res = self._cursor.execute(query, params, *args, **kwargs) if params is not None else self._cursor.execute(query, *args, **kwargs)
            upper = sql_str.upper()
            if "FOR UPDATE" in upper or "PG_ADVISORY" in upper:
                span.mark_lock_acquired()
            span.end(None)
            return res
        except BaseException as exc:
            span.end(exc)
            raise

    def __getattr__(self, name: str) -> Any:
        return getattr(self._cursor, name)

    def __enter__(self) -> TrackedCursor:
        if hasattr(self._cursor, "__enter__"):
            self._cursor.__enter__()
        return self

    def __exit__(self, *args: Any) -> Any:
        if hasattr(self._cursor, "__exit__"):
            return self._cursor.__exit__(*args)
        return None


class TrackedConnection:
    """DB-API 2.0 bağlantısını sararak `.cursor()` ve `.execute()` çağrılarını otomatik izler."""

    def __init__(self, probe: Probe, conn: Any, scenario: str = "custom") -> None:
        self._probe = probe
        self._conn = conn
        self._scenario = scenario

    def cursor(self, *args: Any, **kwargs: Any) -> TrackedCursor:
        return TrackedCursor(self._probe, self._conn.cursor(*args, **kwargs), self._scenario)

    def execute(self, query: str, params: Any = None, *args: Any, **kwargs: Any) -> Any:
        sql_str = str(query)
        span = self._probe.start_span(
            OperationMeta(
                operation=infer_operation_from_sql(sql_str),
                mechanism=infer_mechanism_from_sql(sql_str),
                scenario=self._scenario,
                resource_key=extract_key_hint(params),
            )
        )
        try:
            res = self._conn.execute(query, params, *args, **kwargs) if params is not None else self._conn.execute(query, *args, **kwargs)
            upper = sql_str.upper()
            if "FOR UPDATE" in upper or "PG_ADVISORY" in upper:
                span.mark_lock_acquired()
            span.end(None)
            return res
        except BaseException as exc:
            span.end(exc)
            raise

    def __getattr__(self, name: str) -> Any:
        return getattr(self._conn, name)

    def __enter__(self) -> TrackedConnection:
        if hasattr(self._conn, "__enter__"):
            self._conn.__enter__()
        return self

    def __exit__(self, *args: Any) -> Any:
        if hasattr(self._conn, "__exit__"):
            return self._conn.__exit__(*args)
        return None


def wrap_cursor(probe: Probe, cursor: Any, scenario: str = "custom") -> TrackedCursor:
    """Mevcut DB-API imlecini LockProbe izleme sarmalayıcısıyla döner."""
    return TrackedCursor(probe, cursor, scenario)


def wrap_connection(probe: Probe, conn: Any, scenario: str = "custom") -> TrackedConnection:
    """Mevcut psycopg/psycopg2/sqlite3 bağlantısını LockProbe ile sarar."""
    return TrackedConnection(probe, conn, scenario)


def instrument_sqlalchemy(probe: Probe, engine: Any, scenario: str = "custom") -> None:
    """SQLAlchemy Engine olaylarına bağlanarak tüm sorguları otomatik izler."""
    from sqlalchemy import event

    @event.listens_for(engine, "before_cursor_execute")
    def _before_exec(
        conn: Any, cursor: Any, statement: str, parameters: Any, context: Any, executemany: bool
    ) -> None:
        span = probe.start_span(
            OperationMeta(
                operation=infer_operation_from_sql(statement),
                mechanism=infer_mechanism_from_sql(statement),
                scenario=scenario,
                resource_key=extract_key_hint(parameters),
            )
        )
        stack: list[tuple[Span, str]] = conn.info.setdefault("_lockprobe_spans", [])
        stack.append((span, statement))

    @event.listens_for(engine, "after_cursor_execute")
    def _after_exec(
        conn: Any, cursor: Any, statement: str, parameters: Any, context: Any, executemany: bool
    ) -> None:
        stack: list[tuple[Span, str]] = conn.info.get("_lockprobe_spans", [])
        if stack:
            span, stmt = stack.pop()
            upper = stmt.upper()
            if "FOR UPDATE" in upper or "PG_ADVISORY" in upper:
                span.mark_lock_acquired()
            span.end(None)

    @event.listens_for(engine, "handle_error")
    def _handle_error(exception_context: Any) -> None:
        conn = getattr(exception_context, "connection", None)
        if conn is None:
            return
        stack: list[tuple[Span, str]] = conn.info.get("_lockprobe_spans", [])
        if stack:
            span, _ = stack.pop()
            span.end(getattr(exception_context, "original_exception", None))
