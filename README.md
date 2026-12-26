# LockProbe — Python Kilitleme ve Gecikme Telemetri SDK'sı

[![Python](https://img.shields.io/badge/Python-3.10%2B-3776AB?logo=python)](https://www.python.org/)
[![License: MIT](https://img.shields.io/badge/License-MIT-green.svg)](LICENSE)

`lockprobe`, Python uygulamalarının veritabanı ve dağıtık kilit katmanlarına **araya girerek (context manager, decorator, DB-API proxy veya SQLAlchemy hook)** işlem gecikmesini, kilit bekleme süresini, sıcak satır yoğunluğunu ve PostgreSQL `pg_locks` / `pg_stat_activity` bloklanma durumunu izleyen; yapılandırılmış loglama yapan ve **LockBench Analiz Panosu**na yüklenebilir CSV telemetrisi üreten açık kaynak Python SDK'sıdır.

---

## Özellikler

- **Sıfır Zorunlu Bağımlılık**: Çekirdek paket yalnızca Python standart kütüphanesiyle çalışır.
- **SQLAlchemy & DB-API 2.0 Yakalayıcıları**:
  - `instrument_sqlalchemy(probe, engine)`: SQLAlchemy `Engine` sorgularını otomatik yakalar ve havuz doluluğunu okur.
  - `wrap_connection(probe, conn)` / `wrap_cursor(probe, cur)`: `psycopg`, `psycopg2` veya `sqlite3` sorgularını araya girerek ölçer.
- **Kilit Bekleme vs. Kritik Bölge Ayrımı (`track`, `async_track`, `@probe.observe`)**: Toplam gecikmenin ne kadarının kilit beklerken (`lock_wait_ms`), ne kadarının iş mantığında (`exec_ms`) harcandığını ayırır.
- **PostgreSQL Kilit Denetçisi (`inspect_pg` / `start_pg_inspector`)**: `pg_locks`, `pg_stat_activity` (`wait_event_type = 'Lock'`) ve havuz doluluğunu periyodik denetleyip loglar.
- **Go SDK ile %100 Uyumlu CSV Şeması**: LockBench arayüzündeki **Karar Rehberi → SDK Telemetri Analizi (CSV)** motoruna doğrudan yüklenir.

---

## Kurulum

### 1. GitHub Üzerinden Kurulum

```bash
pip install "git+https://github.com/kemalaydin/lockprobe-python.git@v0.1.0"
# PostgreSQL veya SQLAlchemy eklentileriyle:
pip install "lockprobe[psycopg] @ git+https://github.com/kemalaydin/lockprobe-python.git@v0.1.0"
pip install "lockprobe[sqlalchemy] @ git+https://github.com/kemalaydin/lockprobe-python.git@v0.1.0"
```

### 2. PyPI Üzerinden Kurulum (Yayınlandıktan Sonra)

```bash
pip install lockprobe
# PostgreSQL veya SQLAlchemy eklentileriyle:
pip install "lockprobe[psycopg]"
pip install "lockprobe[sqlalchemy]"
```

### 3. Yerel Geliştirme / Monorepo İçinden Kurulum

```bash
cd sdk/python
pip install -e ".[dev]"
```

---

## Hızlı Başlangıç

### Yöntem A: `with probe.track(...)` ile Kilit Bekleme Süresini Ayırma

```python
from lockprobe import Config, Probe

probe = Probe(Config(
    service_name="siparis-servisi",
    csv_path="telemetry.csv",
    slow_lock_threshold_ms=30.0,
))

with probe.track(
    operation="deduct_stock",
    mechanism="pg_for_update",
    scenario="inventory_deduction",
    resource_key="sku:42",
) as span:
    # 1. Kilidi al (SELECT ... FOR UPDATE veya Redis SET NX)
    span.mark_lock_acquired()
    # 2. Kritik bölge iş mantığı
    ...

probe.close()
```

### Yöntem B: SQLAlchemy veya `psycopg` Bağlantısına Otomatik Bağlama

```python
from sqlalchemy import create_engine
from lockprobe import Config, Probe, instrument_sqlalchemy, start_pg_inspector

probe = Probe(Config(service_name="api", csv_path="telemetry.csv"))
engine = create_engine("postgresql+psycopg://user:pass@localhost:5432/app")

# Tüm sorguları otomatik izle ve pg_locks durumunu arka planda denetle
instrument_sqlalchemy(probe, engine, scenario="inventory_deduction")
start_pg_inspector(probe, engine, interval_sec=1.0)
```

### Yöntem C: Dekoratör veya `asyncio` ile Kullanım

```python
@probe.observe(operation="reserve_seat", mechanism="pg_skip_locked", scenario="seat_reservation")
def reserve_seat(seat_id: str) -> None:
    ...

# Asenkron (FastAPI vb.) ortamda:
async with probe.async_track(operation="claim_job", mechanism="redis_single", resource_key="job:7") as span:
    span.mark_lock_acquired()
```

---

## Örnek Çalıştırma ve Testler

```bash
cd sdk/python
make test
make demo
```

Üretilen `python-sdk-telemetry-sample.csv` dosyasını LockBench arayüzünde **Karar Rehberi → SDK Telemetri Analizi (CSV)** sekmesine yükleyerek yapay zeka/çok kriterli öneriyi alabilirsiniz.

---

## PyPI ve GitHub'da Yayınlama Adımları

1. [pyproject.toml](pyproject.toml) içindeki `Homepage` / `Repository` URL'lerini kendi GitHub deponuza göre güncelleyin.
2. Yayın öncesi kontrolleri çalıştırın:
   ```bash
   pip install -e ".[dev]"
   pytest -v
   python -m build
   twine check dist/*
   ```
3. Önce TestPyPI üzerinde doğrulayın, ardından PyPI'a yükleyin:
   ```bash
   twine upload --repository testpypi dist/*
   twine upload dist/*
   ```
4. GitHub'da sürüm etiketi (`v0.1.0`) atın:
   ```bash
   git tag v0.1.0
   git push origin v0.1.0
   ```

---

## Lisans

Bu proje [MIT Lisansı](LICENSE) altında sunulmaktadır.
