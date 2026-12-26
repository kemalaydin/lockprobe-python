# Değişiklik Günlüğü (Changelog)

## [v0.1.0] - 2026-12-25

### Eklenenler
- `Probe.track(...)`, `Probe.async_track(...)`, `@probe.observe(...)` ve `StartSpan` / `mark_lock_acquired()` ile kilit bekleme ve kritik bölge ölçümü.
- `wrap_connection` / `wrap_cursor` ile `psycopg`, `psycopg2` ve `sqlite3` bağlantıları için sıfır müdahaleli DB-API 2.0 yakalayıcısı.
- `instrument_sqlalchemy` ile SQLAlchemy `Engine` olayları (`before_cursor_execute`, `after_cursor_execute`, `handle_error`) üzerinden otomatik SQL ve kilit türü izleme.
- `inspect_pg` ve `start_pg_inspector` ile PostgreSQL `pg_locks`, `pg_stat_activity` ve havuz doluluğu denetimi.
- Go SDK (`sdk/go`) ile birebir aynı 17 sütunlu LockBench uyumlu CSV dışa aktarıcısı.
