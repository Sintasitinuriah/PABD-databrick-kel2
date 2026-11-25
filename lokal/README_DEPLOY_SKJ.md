# Panduan Deploy Dashboard Lakehouse NTT di Server Lab SKJ (`/pabd-kel2/`)

Dokumen ini menjelaskan cara men-deploy **Serving Layer (FastAPI + Dashboard Statis)** proyek *Praktikum Data Storage — Kelompok 2* sebagai sub-path `/pabd-kel2/` di Server Lab SKJ tanpa Streamlit, tanpa JVM/Spark saat serving, dan tanpa login Databricks.

---

## 1. Arsitektur Ringkas

```text
Browser / Portal Lab SKJ
        │  HTTPS/HTTP: https://<host-lab-skj>/pabd-kel2/
        ▼
  Nginx Reverse Proxy (sub-path /pabd-kel2/ -> 127.0.0.1:8082/)
        │
        ▼
  Container: pabd-kel2-dashboard (FastAPI + Uvicorn + deltalake, ~512 MB RAM)
   ├── Read-Only mount: delta_data -> /delta:ro   (tabel Bronze/Silver/Gold + _delta_log)
   ├── Read-Only mount: ../bukti  -> /app/bukti:ro (fallback otomatis bila Delta belum dibuat)
   ├── Read-Only mount: ../data   -> /app/data:ro  (fallback titik gempa peta Leaflet)
   ├── Persistent mount: dashboard_logs -> /app/logs (SQLite history log kunjungan website)
   └── Static UI: /app/static/ (Navbar interaktif, Section Box, Leaflet lokal, History Log)
```

**Hirarki Sumber Data (Read-Only):**
1. **Live Delta Lake (`/delta:ro`)** — membaca langsung `gold/prioritas_area`, `gold/status_akses_fasilitas`, `gold/rekap_bantuan`, `silver/quarantine`, `silver/laporan_edge_aktif`, serta histori `_delta_log/*.json` menggunakan `deltalake` (tanpa Spark).
2. **Snapshot JSON Statis (`serving/static/data/snapshot.json`)** — dipakai bila tabel Delta tidak tersedia namun snapshot sudah diekspor.
3. **Fallback `bukti/`** — dipakai otomatis bila tabel Delta maupun snapshot belum ada, sehingga halaman tetap menyala menampilkan ringkasan terverifikasi dari `bukti/M3_*`, `bukti/M4_*`, dan `bukti/M5_*`.

---

## 2. Variabel Environment

| Variabel | Default (Docker) | Keterangan |
|---|---|---|
| `ROOT_PATH` | `/pabd-kel2` | Prefix sub-path reverse proxy (set `""` untuk akses root lokal) |
| `DASHBOARD_PORT` | `8082` | Port host yang di-bind container (`127.0.0.1`/host -> container `:8000`) |
| `DELTA_ROOT` | `/delta` | Direktori akar tabel Delta Lake (mendukung layout `/delta/gold/prioritas_area` maupun `/delta/gold_prioritas_area`) |
| `BUKTI_DIR` | `/app/bukti` | Direktori fallback file ringkasan `bukti/` |
| `DATA_DIR` | `/app/data` | Direktori read-only fallback titik gempa (`bmkg_events.jsonl`, `usgs_indonesia.csv`, `ref_wilayah_ntt.csv`) |
| `LOG_DB_PATH` | `/app/logs/monitoring.db` | Database SQLite ringan (WAL mode) penyimpan log kunjungan website secara persisten |
| `SNAPSHOT_PATH` | `/app/static/data/snapshot.json` | Path opsional snapshot JSON statis |
| `CACHE_TTL_SECONDS` | `15` | Lama cache in-memory untuk pembacaan tabel |
| `CORS_ORIGINS` | `*` | Origin yang diizinkan (bisa dipersempit ke domain portal Lab SKJ) |

---

## 3. Langkah Deploy di Server Lab SKJ (Docker Compose + Nginx)

### A. Build & Jalankan Container Serving

Jalankan dari direktori root repositori:

```bash
# 1. Jalankan khusus service dashboard (ringan, tanpa harus menyalakan Spark)
docker compose -f lokal/docker-compose.yml up -d --build pabd-dashboard

# 2. Pastikan container sehat
docker ps --filter "name=pabd-kel2-dashboard"
curl -s http://127.0.0.1:8082/api/health | python3 -m json.tool
```

### B. (Opsional) Generate / Perbarui Tabel Delta Lake & Snapshot JSON

Jika volume `delta_data` di server masih kosong dan ingin mengisi tabel Delta Lake penuh:

```bash
# Nyalakan compute Spark sementara
docker compose -f lokal/docker-compose.yml up -d delta-lab

# Jalankan pipeline Medallion lengkap + ekspor snapshot JSON statis
docker exec delta-lake-lab bash -lc "cd /workspace && /usr/bin/python3.10 lokal/pipeline_medallion.py --lapisan semua --export-snapshot"

# Setelah selesai, compute Spark dapat dimatikan kembali (pemisahan storage-compute):
# dashboard tetap membaca volume delta_data secara read-only!
docker stop delta-lake-lab
```

Untuk hanya mengekspor ulang snapshot JSON dari tabel Delta yang sudah ada:

```bash
docker exec delta-lake-lab bash -lc "cd /workspace && /usr/bin/python3.10 lokal/pipeline_medallion.py --lapisan snapshot"
```

### C. Konfigurasi Reverse Proxy Nginx (`/pabd-kel2/`)

Salin blok dari [`serving/nginx.pabd-kel2.conf`](../serving/nginx.pabd-kel2.conf) ke dalam blok `server { ... }` portal Lab SKJ (mis. `/etc/nginx/sites-available/lab-skj.conf`):

```nginx
location = /pabd-kel2 {
    return 301 $scheme://$http_host/pabd-kel2/;
}

location /pabd-kel2/ {
    proxy_pass http://127.0.0.1:8082/;
    proxy_http_version 1.1;
    proxy_set_header Host $http_host;
    proxy_set_header X-Real-IP $remote_addr;
    proxy_set_header X-Forwarded-For $proxy_add_x_forwarded_for;
    proxy_set_header X-Forwarded-Proto $scheme;
    proxy_set_header X-Forwarded-Prefix /pabd-kel2;
}
```

Validasi dan reload Nginx:

```bash
sudo nginx -t
sudo systemctl reload nginx
```

Verifikasi akses lewat sub-path:

```bash
curl -I https://<host-lab-skj>/pabd-kel2/
curl -s https://<host-lab-skj>/pabd-kel2/api/health
```

---

## 4. Menyematkan Sebagai Section di Portal Lab SKJ

Dashboard mendukung mode **embed** dengan parameter `?embed=1` yang menyembunyikan header & footer luar agar menyatu rapi di halaman portal utama:

```html
<section id="section-pabd-kel2">
  <iframe
    src="/pabd-kel2/?embed=1"
    title="Dashboard Lakehouse Mitigasi Gempa NTT — Kelompok 2"
    style="width: 100%; min-height: 1100px; border: 0; border-radius: 12px;"
    loading="lazy"
  ></iframe>
</section>
```

---

## 5. Alternatif Pure Static Site (Tanpa Backend Python)

Jika Server Lab SKJ menginginkan penyajian 100% statis (tanpa container FastAPI):

1. Ekspor `serving/static/data/snapshot.json` lewat `lokal/pipeline_medallion.py --lapisan snapshot`.
2. Salin folder `serving/static/` ke direktori web Nginx (mis. `/var/www/pabd-kel2/`).
3. Gunakan **Opsi B** di [`serving/nginx.pabd-kel2.conf`](../serving/nginx.pabd-kel2.conf). Frontend akan otomatis mendeteksi bahwa `./api/snapshot` tidak tersedia dan memuat `./data/snapshot.json`.

---

## 6. Menjalankan Lokal Tanpa Docker (Development)

```bash
cd serving
python -m venv .venv
# Windows: .venv\Scripts\activate | Linux/macOS: source .venv/bin/activate
pip install -r requirements.txt

# Mode lokal di root /
ROOT_PATH="" uvicorn app.main:app --host 127.0.0.1 --port 8082 --reload
```

Buka `http://127.0.0.1:8082/` untuk dashboard atau `http://127.0.0.1:8082/docs` untuk dokumentasi OpenAPI.
