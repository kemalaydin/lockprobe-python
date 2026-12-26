from __future__ import annotations

import functools
import logging
import math
import threading
import time
from contextlib import asynccontextmanager, contextmanager
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any, AsyncIterator, Callable, Iterator, TypeVar

from .csv_exporter import CSVExporter

F = TypeVar("F", bound=Callable[..., Any])


@dataclass
class Config:
    """SDK izleyicisinin çalışma, loglama ve CSV dışa aktarım ayarlarını tutar."""

    service_name: str = "python-service"
    csv_path: str = ""
    slow_lock_threshold_ms: float = 50.0
    flush_interval_sec: float = 1.0
    logger: logging.Logger | None = None
    disable_console_log: bool = False


@dataclass
class OperationMeta:
    """İzlenen işlemin kilitleme mekanizması ve senaryo bağlamını tanımlar."""

    operation: str = "unknown_op"
    mechanism: str = "unknown"
    scenario: str = "custom"
    resource_key: str = "default"


@dataclass
class LockSnapshot:
    """Veritabanı kilit ve bağlantı havuzu anlık durum özetini taşır."""

    captured_at: datetime = field(default_factory=lambda: datetime.now(timezone.utc))
    active_locks: int = 0
    blocked_queries: int = 0
    max_wait_ms: float = 0.0
    pool_acquired_conns: int = 0
    pool_max_conns: int = 0
    pool_utilization_pct: float = 0.0


@dataclass
class TelemetryEvent:
    """Tek bir işlemin süre, kilit bekleme, havuz ve hata kaydıdır."""

    timestamp: datetime
    service_name: str
    operation: str
    mechanism: str
    scenario: str
    resource_key: str
    latency_ms: float
    lock_wait_ms: float
    exec_ms: float
    concurrency: int
    hot_row_ratio: float
    pool_utilization_pct: float
    blocked_queries: int
    deadlock: bool
    retried: int
    succeeded: bool
    error_kind: str


@dataclass
class SummaryStats:
    """SDK tarafından o ana kadar toplanmış özet benchmark metrikleridir."""

    total_ops: int
    success_ops: int
    failed_ops: int
    deadlock_count: int
    retry_count: int
    p50_ms: float
    p95_ms: float
    p99_ms: float
    avg_lock_wait_ms: float
    hot_row_ratio: float
    last_snapshot: LockSnapshot


class Span:
    """Tek bir işlemin kilit alma ve kritik bölge sürelerini ayrı ayrı ölçer."""

    def __init__(self, probe: Probe, meta: OperationMeta, concurrency: int) -> None:
        self._probe = probe
        self._meta = meta
        self._start_ns = time.perf_counter_ns()
        self._lock_acquired_ns: int | None = None
        self._retried = 0
        self._concurrency = concurrency
        self._ended = False

    def mark_lock_acquired(self) -> None:
        """Kilidin elde edildiği anı işaretler (kilit bekleme süresini ayırmak için)."""
        self._lock_acquired_ns = time.perf_counter_ns()

    def add_retry(self, count: int = 1) -> None:
        """İşlem sırasında yapılan yeniden deneme sayısını artırır."""
        self._retried += max(1, count)

    def end(self, exc: BaseException | None = None) -> TelemetryEvent:
        """İzlemeyi sonlandırır, süreyi hesaplar, loglar ve CSV kuyruğuna ekler."""
        if self._ended:
            raise RuntimeError("Span zaten sonlandırılmış")
        self._ended = True

        end_ns = time.perf_counter_ns()
        self._probe._dec_inflight()

        total_ms = (end_ns - self._start_ns) / 1_000_000.0
        if self._lock_acquired_ns is not None:
            lock_wait_ms = (self._lock_acquired_ns - self._start_ns) / 1_000_000.0
            exec_ms = (end_ns - self._lock_acquired_ns) / 1_000_000.0
        else:
            lock_wait_ms = 0.0
            exec_ms = total_ms

        err_kind, is_deadlock = classify_error(exc)
        ev = TelemetryEvent(
            timestamp=datetime.now(timezone.utc),
            service_name=self._probe.config.service_name,
            operation=self._meta.operation or "unknown_op",
            mechanism=self._meta.mechanism or "unknown",
            scenario=self._meta.scenario or "custom",
            resource_key=self._meta.resource_key or "default",
            latency_ms=round(total_ms, 2),
            lock_wait_ms=round(lock_wait_ms, 2),
            exec_ms=round(exec_ms, 2),
            concurrency=self._concurrency,
            hot_row_ratio=0.0,
            pool_utilization_pct=0.0,
            blocked_queries=0,
            deadlock=is_deadlock,
            retried=self._retried,
            succeeded=exc is None,
            error_kind=err_kind,
        )
        self._probe._record_event(ev, exc)
        return ev


class Probe:
    """Uygulama koduna araya girerek süre takibi, kilit denetimi, loglama ve CSV üretimi yapar."""

    def __init__(self, config: Config | None = None) -> None:
        cfg = config or Config()
        if not cfg.service_name.strip():
            cfg.service_name = "python-service"
        if cfg.slow_lock_threshold_ms <= 0:
            cfg.slow_lock_threshold_ms = 50.0
        if cfg.flush_interval_sec <= 0:
            cfg.flush_interval_sec = 1.0
        self.config = cfg

        self.logger = cfg.logger or self._build_default_logger(cfg.disable_console_log)

        self._inflight = 0
        self._inflight_lock = threading.Lock()

        self._mu = threading.Lock()
        self._events: list[TelemetryEvent] = []
        self._latencies: list[float] = []
        self._lock_wait_sum = 0.0
        self._total_ops = 0
        self._success_ops = 0
        self._failed_ops = 0
        self._deadlock_count = 0
        self._retry_count = 0
        self._key_counts: dict[str, int] = {}
        self._last_snapshot = LockSnapshot()

        self._exporter = CSVExporter(cfg.csv_path) if cfg.csv_path.strip() else None
        self._stop_event = threading.Event()
        self._closed = False
        self._flush_thread = threading.Thread(
            target=self._flush_loop, name="lockprobe-csv-flush", daemon=True
        )
        self._flush_thread.start()

    @staticmethod
    def _build_default_logger(disabled: bool) -> logging.Logger:
        logger = logging.getLogger("lockprobe")
        if not logger.handlers:
            if disabled:
                logger.addHandler(logging.NullHandler())
            else:
                handler = logging.StreamHandler()
                formatter = logging.Formatter(
                    "time=%(asctime)s level=%(levelname)s msg=%(message)s"
                )
                handler.setFormatter(formatter)
                logger.addHandler(handler)
            logger.setLevel(logging.INFO)
            logger.propagate = False
        return logger

    def _inc_inflight(self) -> int:
        with self._inflight_lock:
            self._inflight += 1
            return self._inflight

    def _dec_inflight(self) -> None:
        with self._inflight_lock:
            self._inflight = max(0, self._inflight - 1)

    def start_span(self, meta: OperationMeta | None = None) -> Span:
        """İşlem başlangıcında yeni bir ölçüm aralığı (Span) başlatır."""
        conc = self._inc_inflight()
        return Span(self, meta or OperationMeta(), conc)

    @contextmanager
    def track(
        self,
        operation: str = "unknown_op",
        mechanism: str = "unknown",
        scenario: str = "custom",
        resource_key: str = "default",
    ) -> Iterator[Span]:
        """Senkron `with probe.track(...)` bloğu olarak araya girer ve kilit süresini ölçer."""
        span = self.start_span(
            OperationMeta(
                operation=operation,
                mechanism=mechanism,
                scenario=scenario,
                resource_key=resource_key,
            )
        )
        try:
            yield span
        except BaseException as exc:
            span.end(exc)
            raise
        else:
            span.end(None)

    @asynccontextmanager
    async def async_track(
        self,
        operation: str = "unknown_op",
        mechanism: str = "unknown",
        scenario: str = "custom",
        resource_key: str = "default",
    ) -> AsyncIterator[Span]:
        """Asenkron `async with probe.async_track(...)` bloğu olarak araya girer."""
        span = self.start_span(
            OperationMeta(
                operation=operation,
                mechanism=mechanism,
                scenario=scenario,
                resource_key=resource_key,
            )
        )
        try:
            yield span
        except BaseException as exc:
            span.end(exc)
            raise
        else:
            span.end(None)

    def observe(
        self,
        operation: str | None = None,
        mechanism: str = "unknown",
        scenario: str = "custom",
        key_arg: str | None = None,
    ) -> Callable[[F], F]:
        """Fonksiyonları `@probe.observe(...)` dekoratörüyle otomatik izler."""

        def decorator(fn: F) -> F:
            op_name = operation or fn.__name__

            @functools.wraps(fn)
            def wrapper(*args: Any, **kwargs: Any) -> Any:
                rkey = "default"
                if key_arg and key_arg in kwargs:
                    rkey = str(kwargs[key_arg])
                elif args:
                    rkey = str(args[0])[:32]
                with self.track(
                    operation=op_name,
                    mechanism=mechanism,
                    scenario=scenario,
                    resource_key=rkey,
                ):
                    return fn(*args, **kwargs)

            return wrapper  # type: ignore[return-value]

        return decorator

    def update_snapshot(self, snapshot: LockSnapshot) -> None:
        """PostgreSQL kilit denetleyicisinden gelen anlık durumu kaydeder."""
        with self._mu:
            self._last_snapshot = snapshot

        if snapshot.blocked_queries > 0:
            self.logger.warning(
                '"veritabanında kilit bekleyen sorgular tespit edildi" '
                "blocked_queries=%d active_locks=%d max_wait_ms=%.2f pool_util_pct=%.2f",
                snapshot.blocked_queries,
                snapshot.active_locks,
                snapshot.max_wait_ms,
                snapshot.pool_utilization_pct,
            )

    def _record_event(self, ev: TelemetryEvent, exc: BaseException | None) -> None:
        with self._mu:
            self._total_ops += 1
            if ev.succeeded:
                self._success_ops += 1
            else:
                self._failed_ops += 1
            if ev.deadlock:
                self._deadlock_count += 1
            self._retry_count += ev.retried
            self._lock_wait_sum += ev.lock_wait_ms
            self._latencies.append(ev.latency_ms)
            self._key_counts[ev.resource_key] = self._key_counts.get(ev.resource_key, 0) + 1

            ev.hot_row_ratio = round(compute_hot_row_ratio(self._key_counts, self._total_ops), 4)
            ev.pool_utilization_pct = round(self._last_snapshot.pool_utilization_pct, 2)
            ev.blocked_queries = self._last_snapshot.blocked_queries
            self._events.append(ev)

        if ev.deadlock:
            self.logger.error(
                '"deadlock tespit edildi" op=%s mechanism=%s key=%s latency_ms=%.2f',
                ev.operation,
                ev.mechanism,
                ev.resource_key,
                ev.latency_ms,
            )
        elif not ev.succeeded:
            self.logger.warning(
                '"işlem hatayla sonuçlandı" op=%s mechanism=%s error_kind=%s latency_ms=%.2f',
                ev.operation,
                ev.mechanism,
                ev.error_kind,
                ev.latency_ms,
            )
            if exc is not None:
                self.logger.debug("hata detayı: %s", exc)
        elif (
            ev.lock_wait_ms >= self.config.slow_lock_threshold_ms
            or ev.latency_ms >= self.config.slow_lock_threshold_ms * 2
        ):
            self.logger.warning(
                '"yüksek kilit bekleme süresi" op=%s mechanism=%s key=%s '
                "lock_wait_ms=%.2f latency_ms=%.2f concurrency=%d",
                ev.operation,
                ev.mechanism,
                ev.resource_key,
                ev.lock_wait_ms,
                ev.latency_ms,
                ev.concurrency,
            )

    def stats(self) -> SummaryStats:
        """O ana kadar birikmiş özet benchmark istatistiklerini döndürür."""
        with self._mu:
            lats = sorted(self._latencies)
            avg_wait = (self._lock_wait_sum / self._total_ops) if self._total_ops > 0 else 0.0
            return SummaryStats(
                total_ops=self._total_ops,
                success_ops=self._success_ops,
                failed_ops=self._failed_ops,
                deadlock_count=self._deadlock_count,
                retry_count=self._retry_count,
                p50_ms=round(percentile(lats, 0.50), 2),
                p95_ms=round(percentile(lats, 0.95), 2),
                p99_ms=round(percentile(lats, 0.99), 2),
                avg_lock_wait_ms=round(avg_wait, 2),
                hot_row_ratio=round(compute_hot_row_ratio(self._key_counts, self._total_ops), 4),
                last_snapshot=self._last_snapshot,
            )

    def flush(self) -> None:
        """Bellekte bekleyen tüm olayları CSV dosyasına yazar."""
        if self._exporter is None:
            return
        with self._mu:
            if not self._events:
                return
            batch = list(self._events)
            self._events.clear()
        self._exporter.write_batch(batch)

    def close(self) -> None:
        """Arka plan yazıcısını durdurur, kalan olayları boşaltır ve CSV dosyasını kapatır."""
        if self._closed:
            return
        self._closed = True
        self._stop_event.set()
        if self._flush_thread.is_alive():
            self._flush_thread.join(timeout=2.0)
        self.flush()
        if self._exporter is not None:
            self._exporter.close()

    def __enter__(self) -> Probe:
        return self

    def __exit__(self, *_: Any) -> None:
        self.close()

    def _flush_loop(self) -> None:
        while not self._stop_event.wait(self.config.flush_interval_sec):
            try:
                self.flush()
            except Exception:
                # Arka plan döngüsü uygulama akışını kesmemelidir
                pass


def compute_hot_row_ratio(counts: dict[str, int], total: int) -> float:
    """En sık erişilen %10 anahtarın toplam trafik içindeki payını hesaplar."""
    if total <= 0 or not counts:
        return 0.0
    vals = sorted(counts.values(), reverse=True)
    top_n = max(1, math.ceil(len(vals) * 0.1))
    return sum(vals[:top_n]) / total


def classify_error(exc: BaseException | None) -> tuple[str, bool]:
    """PostgreSQL SQLSTATE kodları ve hata mesajlarından kilit/deadlock sınıfını çıkarır."""
    if exc is None:
        return "", False

    sqlstate = getattr(exc, "sqlstate", None) or getattr(exc, "pgcode", None)
    if sqlstate == "40P01":
        return "deadlock_detected", True
    if sqlstate == "40001":
        return "serialization_failure", True
    if sqlstate == "55P03":
        return "lock_not_available", False
    if sqlstate == "57014":
        return "lock_timeout", False

    if isinstance(exc, TimeoutError):
        return "timeout", False

    msg = str(exc).lower()
    if "40p01" in msg or "deadlock" in msg:
        return "deadlock_detected", True
    if "40001" in msg or "could not serialize" in msg:
        return "serialization_failure", True
    if (
        "55p03" in msg
        or "lock_timeout" in msg
        or "lock wait" in msg
        or "could not obtain lock" in msg
    ):
        return "lock_contention", False
    if "timeout" in msg:
        return "timeout", False
    return "error", False


def percentile(sorted_vals: list[float], p: float) -> float:
    """Sıralanmış listeden lineer interpolasyonlu yüzdelik hesaplar."""
    n = len(sorted_vals)
    if n == 0:
        return 0.0
    if n == 1:
        return sorted_vals[0]
    idx = p * (n - 1)
    lo = int(math.floor(idx))
    hi = int(math.ceil(idx))
    if lo == hi:
        return sorted_vals[lo]
    frac = idx - lo
    return sorted_vals[lo] * (1.0 - frac) + sorted_vals[hi] * frac
