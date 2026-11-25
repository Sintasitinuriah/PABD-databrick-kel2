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

Lihat panduan lengkap deploy Server Lab SKJ di [`lokal/README_DEPLOY_SKJ.md`](lokal/README_DEPLOY_SKJ.md).
