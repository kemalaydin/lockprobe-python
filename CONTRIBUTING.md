# Katkıda Bulunma Rehberi

`lockprobe` Python SDK projesine katkı sağlamak istediğiniz için teşekkür ederiz.

## Geliştirme Kurulumu

```bash
python3 -m pip install -e ".[dev]"
```

## Doğrulama Komutları

```bash
python3 -m unittest discover -s tests -v
python3 -m build
```

## Kod Kuralları

- Çekirdek paket standart Python kütüphanesi dışında zorunlu bağımlılık almamalıdır (`psycopg`, `sqlalchemy` isteğe bağlı eklenti olarak kalmalıdır).
- Dışa açık tüm sınıf ve fonksiyonlarda tip ipuçları (PEP 484) bulunmalıdır.
- CSV sütun sırası LockBench `advisor` motoru ve `sdk/go` ile birebir uyumlu kalmalıdır.
