# Praktikum Data Storage — Lakehouse Mitigasi Gempa NTT (Kelompok 2)

Implementasi **Medallion Architecture (`Bronze → Silver / Quarantine → Gold`)** berbasis **Delta Lake** untuk studi kasus mitigasi gempa bumi Nusa Tenggara Timur (NTT), dilengkapi **Serving Layer ringan (FastAPI + Dashboard HTML/CSS/JS)** yang siap di-deploy sebagai sub-path `/pabd-kel2/` di Server Lab SKJ tanpa Streamlit maupun login Databricks.

> **Catatan Sumber Data:** Data gempa bumi bersumber dari **BMKG TEWS** & **USGS FDSN** (asli). Data laporan lapangan Edge Node BPBD, populasi, dan indeks risiko wilayah NTT adalah **data sintetis berlabel** untuk keperluan praktikum.

## Struktur Repositori

| Direktori / File | Fungsi |
|---|---|
| `lokal/pipeline_medallion.py` | Pipeline Spark + Delta Lake (Bronze, Silver + Quarantine + `MERGE`, Gold, Gerbang M3, serta ekspor opsional `--export-snapshot`) |
| `lokal/eksperimen_storage.py` | Enam eksperimen lapisan penyimpanan Delta Lake (E1–E6) |
| `lokal/docker-compose.yml` | Orkestrasi container Spark/Delta (`delta-lab`) dan Serving Layer (`pabd-dashboard`) |
| `lokal/README_DEPLOY_SKJ.md` | Panduan lengkap deploy sub-path `/pabd-kel2/` di Server Lab SKJ |
| `serving/app/` | Backend API read-only (FastAPI + `deltalake`) dengan fallback otomatis ke snapshot JSON / `bukti/` |
| `serving/static/` | Dashboard statis responsif (HTML/CSS/JS + Chart.js), mendukung mode `?embed=1` dan pure static site |
| `serving/nginx.pabd-kel2.conf` | Contoh konfigurasi reverse proxy Nginx (Opsi A: FastAPI proxy, Opsi B: pure static site) |
| `cloud/` | Notebook Databricks Free Edition (`NOTEBOOK_MEDALLION_DATABRICKS.py`) & definisi dashboard Gold |
| `bukti/` | Artefak verifikasi lokal & cloud (`M3_*`, `M4_*`, `M5_*`) |

## Quickstart Serving Dashboard

### Menggunakan Docker Compose
```bash
docker compose -f lokal/docker-compose.yml up -d --build pabd-dashboard
```
Dashboard aktif di `http://127.0.0.1:8082/` (atau lewat Nginx di `/pabd-kel2/`).

### Menjalankan Ekspor Snapshot JSON Statis (Opsional)
```bash
docker exec delta-lake-lab bash -lc "cd /workspace && /usr/bin/python3.10 lokal/pipeline_medallion.py --lapisan semua --export-snapshot"
```
File output tersimpan di `serving/static/data/snapshot.json` dan dapat disajikan langsung oleh Nginx tanpa container backend.

### Integrasi Portal Gempa NTT (`/api/v1`)
Serving layer juga menyediakan API publik `/api/v1` sesuai kontrak portal Gempa NTT (`Gempa-NTT/docs/openapi.json`). Kode adapternya ada di `serving/app/public_api.py`. Endpoint lama `/api/*` dan dashboard statis tidak berubah.

| Endpoint | Sumber tabel |
| --- | --- |
| `/overview`, `/earthquakes`, `/earthquakes/{id}`, `/earthquakes/map`, `/earthquakes/statistics`, `/earthquakes/export` | `silver.gempa_tervalidasi` (BMKG + USGS) |
| `/impact` | `gold.prioritas_area`, `gold.status_akses_fasilitas`, `gold.rekap_bantuan` |

1. Bangun tabel Delta, lalu jalankan serving:
   ```bash
   docker exec delta-lake-lab bash -lc "cd /workspace && /usr/bin/python3.10 lokal/pipeline_medallion.py --lapisan semua"
   docker compose -f lokal/docker-compose.yml up -d --build pabd-dashboard
   ```
   Cek `http://127.0.0.1:8082/api/v1/overview?scope=id`.
2. Di folder Gempa-NTT, isi `.env` dengan `API_UPSTREAM=http://host.docker.internal:8082`, lalu jalankan `docker compose up -d --build web`.

Catatan data: laporan lapangan dan populasi wilayah di repo ini sintetis, jadi `/impact` melaporkan `reports.status = "simulation"` dan `population = null`. Portal publik akan menampilkan daftar wilayah dan jumlah gempa, tetapi menyembunyikan skor, akses fasilitas, dan kebutuhan sampai Gold dibangun dari laporan resmi. Bila tabel Delta belum ada, katalog memakai berkas mentah di `data/` dengan `meta.partial = true`.

Uji adapter tanpa Spark: `cd serving && python -m unittest tests.test_public_api`.

Lihat panduan lengkap deploy Server Lab SKJ di [`lokal/README_DEPLOY_SKJ.md`](lokal/README_DEPLOY_SKJ.md).
