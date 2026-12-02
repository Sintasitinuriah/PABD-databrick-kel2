"""FastAPI Serving Layer untuk Dashboard Lakehouse Mitigasi Gempa NTT (Kelompok 2)."""
from __future__ import annotations

import threading
import time
from typing import Any

from fastapi import FastAPI, HTTPException, Query, Request
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel, Field

from app.config import Settings
from app.delta_reader import LakehouseRepository
from app.public_api import create_public_api
from app.visit_logger import VisitLogStore

STATIC_IGNORE_PREFIXES = ("/css/", "/js/", "/vendor/", "/static/", "/favicon")
STATIC_IGNORE_SUFFIXES = (".css", ".js", ".map", ".png", ".jpg", ".svg", ".ico", ".woff", ".woff2")


def _matches_text(value: Any, query: str | None) -> bool:
    if not query:
        return True
    return query.strip().lower() in str(value or "").lower()


def _infer_section_from_path(path: str) -> str:
    p = (path or "/").lower()
    if p in ("/", "/index.html"):
        return "dashboard"
    if "/map/" in p:
        return "peta-gempa"
    if "/gold/" in p:
        return "gold-analitik"
    if "/silver/" in p:
        return "quarantine"
    if "/delta/" in p:
        return "delta-log"
    if "/history/" in p:
        return "history-log"
    if "/overview" in p or "/snapshot" in p:
        return "overview"
    if "/health" in p:
        return "health"
    return "api"


def _extract_client_ip(request: Request) -> str:
    xff = request.headers.get("x-forwarded-for")
    if xff:
        return xff.split(",")[0].strip()
    xri = request.headers.get("x-real-ip")
    if xri:
        return xri.strip()
    if request.client:
        return request.client.host
    return "unknown"


class VisitEventPayload(BaseModel):
    section: str = Field(..., min_length=1, max_length=64, description="Nama section/tab yang dibuka")
    path: str = Field(default="/", max_length=180, description="Path halaman atau sub-path")


def _warm_public_api(public_api: Any) -> None:
    try:
        public_api.state.store.get()
    except Exception:
        pass  # Request berikutnya akan mencoba lagi dan mengembalikan 503 bila tetap gagal.


def create_app(settings: Settings | None = None) -> FastAPI:
    cfg = settings or Settings.from_env()
    repo = LakehouseRepository(cfg)
    visit_store = VisitLogStore(cfg.log_db_path)

    application = FastAPI(
        title=cfg.app_title,
        version=cfg.app_version,
        description=(
            "API read-only ringan untuk menyajikan hasil Medallion Architecture "
            "(Bronze → Silver/Quarantine → Gold) berbasis Delta Lake, peta geospasial gempa NTT, "
            "serta monitoring history log pembaruan data & kunjungan website."
        ),
    )

    if cfg.root_path:
        @application.middleware("http")
        async def _ensure_root_path(request: Request, call_next):
            if not request.scope.get("root_path"):
                request.scope["root_path"] = cfg.root_path
            return await call_next(request)

    @application.middleware("http")
    async def _track_visits(request: Request, call_next):
        start = time.perf_counter()
        response = await call_next(request)
        duration_ms = (time.perf_counter() - start) * 1000.0

        req_path = request.url.path or "/"
        low = req_path.lower()
        should_skip = (
            request.method.upper() == "OPTIONS"
            or low.startswith(STATIC_IGNORE_PREFIXES)
            or low.endswith(STATIC_IGNORE_SUFFIXES)
            or low == "/api/history/visit"
            or low == "/api/history/logs"
        )
        if not should_skip:
            try:
                visit_store.record_visit(
                    method=request.method,
                    path=req_path,
                    section=_infer_section_from_path(req_path),
                    status_code=response.status_code,
                    duration_ms=duration_ms,
                    client_ip=_extract_client_ip(request),
                    user_agent=request.headers.get("user-agent"),
                    event_kind="request",
                )
            except Exception:
                # Jangan pernah menggagalkan respons utama karena error penulisan log
                pass
        return response

    application.add_middleware(
        CORSMiddleware,
        allow_origins=cfg.cors_origins,
        allow_credentials=False,
        allow_methods=["GET", "POST", "HEAD", "OPTIONS"],
        allow_headers=["*"],
    )

    application.state.settings = cfg
    application.state.repo = repo
    application.state.visit_store = visit_store

    @application.get("/api/health", tags=["Sistem"])
    def health(refresh: bool = Query(False, description="Paksa muat ulang cache sumber data")):
        snap = repo.load_snapshot(force_refresh=refresh)
        meta = snap.get("meta") or {}
        visit_summary = visit_store.get_summary()
        return {
            "status": "ok",
            "app": cfg.app_title,
            "version": cfg.app_version,
            "root_path": cfg.root_path or "/",
            "data_source": meta.get("data_source"),
            "data_source_label": meta.get("data_source_label"),
            "partial": bool(meta.get("partial", False)),
            "generated_at": meta.get("generated_at"),
            "available_delta_tables": repo.available_delta_tables(),
            "engine": repo.get_engine_info(),
            "visits_total": visit_summary["total_visits"],
        }

    @application.get("/api/snapshot", tags=["Snapshot"])
    def get_snapshot(refresh: bool = Query(False)):
        return JSONResponse(content=repo.load_snapshot(force_refresh=refresh))

    @application.get("/api/overview", tags=["Medallion"])
    def get_overview(refresh: bool = Query(False)):
        snap = repo.load_snapshot(force_refresh=refresh)
        return {
            "meta": snap.get("meta"),
            "kpis": snap.get("overview", {}).get("kpis"),
            "medallion": snap.get("overview", {}).get("medallion"),
            "experiments": snap.get("overview", {}).get("experiments", []),
        }

    @application.get("/api/map/earthquakes", tags=["Geospasial"])
    def get_map_earthquakes(
        min_mag: float | None = Query(None, ge=0, le=10, description="Filter magnitudo minimum"),
        sumber: str | None = Query(None, description="Filter sumber gempa (BMKG / USGS)"),
    ):
        snap = repo.load_snapshot()
        geo = dict(snap.get("geospatial") or {})
        ntt_events = list(geo.get("ntt_events") or [])
        id_events = list(geo.get("indonesia_events") or [])

        def _keep(ev: dict[str, Any]) -> bool:
            if min_mag is not None and float(ev.get("magnitudo") or 0.0) < min_mag:
                return False
            if sumber and sumber.lower() != "semua" and str(ev.get("sumber") or "").lower() != sumber.lower():
                return False
            return True

        geo["ntt_events"] = [e for e in ntt_events if _keep(e)]
        geo["indonesia_events"] = [e for e in id_events if _keep(e)]
        return {
            "meta": snap.get("meta"),
            "geospatial": geo,
        }

    @application.get("/api/gold/prioritas-area", tags=["Gold"])
    def get_prioritas_area(
        wilayah: str | None = Query(None, description="Filter nama atau kode wilayah NTT"),
        status_akses: str | None = Query(
            None,
            pattern="^(semua|putus|terbatas|aman)?$",
            description="Filter kondisi akses jalan: putus, terbatas, aman, atau semua",
        ),
        min_skor: float | None = Query(None, ge=0, description="Batas bawah skor prioritas"),
        sort_by: str = Query("skor_prioritas", description="Kolom pengurutan"),
        order: str = Query("desc", pattern="^(asc|desc)$"),
    ):
        snap = repo.load_snapshot()
        rows: list[dict[str, Any]] = list(snap.get("gold", {}).get("prioritas_area", []))

        filtered = []
        for r in rows:
            if wilayah and not (
                _matches_text(r.get("nama_wilayah"), wilayah)
                or _matches_text(r.get("wilayah_id"), wilayah)
            ):
                continue
            if min_skor is not None and float(r.get("skor_prioritas") or 0) < min_skor:
                continue
            if status_akses and status_akses != "semua":
                j_putus = int(r.get("jalan_putus") or 0)
                j_terbatas = int(r.get("jalan_terbatas") or 0)
                if status_akses == "putus" and j_putus <= 0:
                    continue
                if status_akses == "terbatas" and j_terbatas <= 0:
                    continue
                if status_akses == "aman" and (j_putus > 0 or j_terbatas > 0):
                    continue
            filtered.append(r)

        allowed_sort = {
            "skor_prioritas",
            "jiwa_terdampak",
            "jalan_putus",
            "jumlah_gempa",
            "mag_maks",
            "nama_wilayah",
            "indeks_risiko",
        }
        key_col = sort_by if sort_by in allowed_sort else "skor_prioritas"
        reverse = order == "desc"

        if key_col == "nama_wilayah":
            filtered.sort(key=lambda x: str(x.get("nama_wilayah") or ""), reverse=reverse)
        else:
            filtered.sort(key=lambda x: float(x.get(key_col) or 0), reverse=reverse)

        return {
            "meta": snap.get("meta"),
            "total": len(filtered),
            "rows": filtered,
        }

    @application.get("/api/gold/akses-fasilitas", tags=["Gold"])
    def get_akses_fasilitas(
        wilayah: str | None = Query(None, description="Filter nama atau kode wilayah NTT"),
        jenis_fasilitas: str | None = Query(None, description="Filter jenis fasilitas (puskesmas, sekolah, jembatan, gudang)"),
        status_akses: str | None = Query(
            None,
            pattern="^(semua|putus|terbatas|lancar)?$",
            description="Tampilkan baris yang memiliki akses putus/terbatas/lancar > 0",
        ),
    ):
        snap = repo.load_snapshot()
        rows: list[dict[str, Any]] = list(snap.get("gold", {}).get("status_akses_fasilitas", []))

        filtered = []
        for r in rows:
            if wilayah and not (
                _matches_text(r.get("nama_wilayah"), wilayah)
                or _matches_text(r.get("wilayah_id"), wilayah)
            ):
                continue
            if jenis_fasilitas and jenis_fasilitas.lower() != "semua" and not _matches_text(
                r.get("jenis_fasilitas"), jenis_fasilitas
            ):
                continue
            if status_akses and status_akses != "semua":
                col = f"akses_{status_akses}"
                if int(r.get(col) or 0) <= 0:
                    continue
            filtered.append(r)

        by_facility: dict[str, dict[str, Any]] = {}
        for r in filtered:
            fac = str(r.get("jenis_fasilitas") or "lainnya")
            bucket = by_facility.setdefault(
                fac,
                {
                    "jenis_fasilitas": fac,
                    "jumlah_fasilitas": 0,
                    "akses_putus": 0,
                    "akses_terbatas": 0,
                    "akses_lancar": 0,
                },
            )
            bucket["jumlah_fasilitas"] += int(r.get("jumlah_fasilitas") or 0)
            bucket["akses_putus"] += int(r.get("akses_putus") or 0)
            bucket["akses_terbatas"] += int(r.get("akses_terbatas") or 0)
            bucket["akses_lancar"] += int(r.get("akses_lancar") or 0)

        summary = sorted(by_facility.values(), key=lambda x: x["akses_putus"], reverse=True)
        return {
            "meta": snap.get("meta"),
            "total": len(filtered),
            "summary_by_facility": summary,
            "rows": filtered,
        }

    @application.get("/api/gold/rekap-bantuan", tags=["Gold"])
    def get_rekap_bantuan(
        wilayah: str | None = Query(None, description="Filter nama atau kode wilayah NTT"),
        kebutuhan_utama: str | None = Query(None, description="Filter kebutuhan (air bersih, pangan, medis, tenda)"),
    ):
        snap = repo.load_snapshot()
        rows: list[dict[str, Any]] = list(snap.get("gold", {}).get("rekap_bantuan", []))

        filtered = []
        for r in rows:
            if wilayah and not (
                _matches_text(r.get("nama_wilayah"), wilayah)
                or _matches_text(r.get("wilayah_id"), wilayah)
            ):
                continue
            if kebutuhan_utama and kebutuhan_utama.lower() != "semua" and not _matches_text(
                r.get("kebutuhan_utama"), kebutuhan_utama
            ):
                continue
            filtered.append(r)

        by_need: dict[str, dict[str, Any]] = {}
        for r in filtered:
            need = str(r.get("kebutuhan_utama") or "lainnya")
            bucket = by_need.setdefault(
                need, {"kebutuhan_utama": need, "jumlah_laporan": 0, "jiwa_terdampak": 0}
            )
            bucket["jumlah_laporan"] += int(r.get("jumlah_laporan") or 0)
            bucket["jiwa_terdampak"] += int(r.get("jiwa_terdampak") or 0)

        summary = sorted(by_need.values(), key=lambda x: x["jiwa_terdampak"], reverse=True)
        return {
            "meta": snap.get("meta"),
            "total": len(filtered),
            "summary_by_need": summary,
            "rows": filtered,
        }

    @application.get("/api/silver/quarantine", tags=["Silver & Audit"])
    def get_quarantine(
        alasan: str | None = Query(None, description="Filter alasan penolakan"),
        jenis_record: str | None = Query(None, description="Filter jenis record (gempa / laporan_edge)"),
        search: str | None = Query(None, description="Cari pada record_id, sumber, atau payload"),
        limit: int = Query(200, ge=1, le=1000),
    ):
        snap = repo.load_snapshot()
        silver = snap.get("silver", {})
        summary = list(silver.get("quarantine_summary", []))
        rows = list(silver.get("quarantine_rows", []))

        filtered_rows = []
        for r in rows:
            if alasan and alasan.lower() != "semua" and str(r.get("alasan") or "") != alasan:
                continue
            if jenis_record and jenis_record.lower() != "semua" and str(r.get("jenis_record") or "") != jenis_record:
                continue
            if search and not (
                _matches_text(r.get("record_id"), search)
                or _matches_text(r.get("alasan"), search)
                or _matches_text(r.get("sumber"), search)
                or _matches_text(r.get("payload_ringkas"), search)
            ):
                continue
            filtered_rows.append(r)

        filtered_summary = [
            s
            for s in summary
            if (not alasan or alasan.lower() == "semua" or s.get("alasan") == alasan)
            and (not jenis_record or jenis_record.lower() == "semua" or s.get("jenis_record") == jenis_record)
        ]

        return {
            "meta": snap.get("meta"),
            "total_quarantine": sum(int(s.get("jumlah") or 0) for s in filtered_summary),
            "summary": filtered_summary,
            "rows_total": len(filtered_rows),
            "rows": filtered_rows[:limit],
        }

    @application.get("/api/delta/history", tags=["Delta Log & ACID"])
    def get_delta_history(
        table: str | None = Query(
            None,
            description="Nama tabel (mis. silver.laporan_edge_aktif, gold.prioritas_area)",
        ),
    ):
        snap = repo.load_snapshot()
        delta_log = snap.get("delta_log") or {}
        tables: dict[str, Any] = delta_log.get("tables") or {}

        if table:
            if table not in tables:
                raise HTTPException(
                    status_code=404,
                    detail=f"Histori _delta_log untuk tabel '{table}' tidak tersedia. Pilihan: {sorted(tables.keys())}",
                )
            selected_name = table
            selected = tables[table]
        else:
            selected_name = delta_log.get("default_table") or next(iter(tables.keys()), None)
            selected = tables.get(selected_name) if selected_name else None

        return {
            "meta": snap.get("meta"),
            "selected_table": selected_name,
            "available_tables": sorted(tables.keys()),
            "history": selected,
            "time_travel": delta_log.get("time_travel"),
        }

    @application.post("/api/history/visit", tags=["History Log Monitoring"])
    def log_section_visit(payload: VisitEventPayload, request: Request):
        entry = visit_store.record_visit(
            method="VIEW",
            path=payload.path,
            section=payload.section,
            status_code=200,
            duration_ms=0.0,
            client_ip=_extract_client_ip(request),
            user_agent=request.headers.get("user-agent"),
            event_kind="section_view",
        )
        return {"status": "recorded", "entry": entry}

    @application.get("/api/history/logs", tags=["History Log Monitoring"])
    def get_history_logs(
        log_type: str = Query("all", pattern="^(all|data|visit)$", description="Filter: all, data, atau visit"),
        search: str | None = Query(None, description="Kata kunci pencarian log"),
        limit: int = Query(80, ge=1, le=300),
    ):
        snap = repo.load_snapshot()
        raw_data_logs: list[dict[str, Any]] = list(snap.get("data_logs") or repo.build_data_update_logs(snap))
        visit_summary = visit_store.get_summary()
        raw_visit_logs = visit_store.query_visits(limit=limit, search=search)

        filtered_data_logs = [
            d
            for d in raw_data_logs
            if not search
            or _matches_text(d.get("table"), search)
            or _matches_text(d.get("operation"), search)
            or _matches_text(d.get("summary"), search)
        ]

        normalized_visits = [
            {
                "id": f"visit-{v['id']}",
                "category": "visit",
                "timestamp": v["timestamp"],
                "method": v["method"],
                "path": v["path"],
                "section": v["section"],
                "status_code": v["status_code"],
                "duration_ms": v["duration_ms"],
                "client_ip_masked": v["client_ip_masked"],
                "user_agent_short": v["user_agent_short"],
                "event_kind": v["event_kind"],
                "summary": f"{v['method']} {v['path']} ({v['section']}) · HTTP {v['status_code']}",
            }
            for v in raw_visit_logs
        ]

        if log_type == "data":
            combined = filtered_data_logs[:limit]
        elif log_type == "visit":
            combined = normalized_visits[:limit]
        else:
            combined = sorted(
                filtered_data_logs + normalized_visits,
                key=lambda item: str(item.get("timestamp") or ""),
                reverse=True,
            )[:limit]

        last_data_ts = raw_data_logs[0]["timestamp"] if raw_data_logs else snap.get("meta", {}).get("generated_at")
        return {
            "meta": snap.get("meta"),
            "summary": {
                "total_visits": visit_summary["total_visits"],
                "visits_24h": visit_summary["visits_24h"],
                "unique_clients": visit_summary["unique_clients"],
                "last_visit_at": visit_summary["last_visit_at"],
                "top_sections": visit_summary["top_sections"],
                "total_data_updates": len(raw_data_logs),
                "last_data_update_at": last_data_ts,
                "data_source": (snap.get("meta") or {}).get("data_source"),
            },
            "data_logs": filtered_data_logs[:limit],
            "visit_logs": normalized_visits[:limit],
            "combined_logs": combined,
        }

    # API publik /api/v1 untuk portal Gempa NTT (kontrak Gempa-NTT/docs/openapi.json).
    # Wajib di-mount sebelum StaticFiles "/" agar tidak tertangkap sebagai berkas statis.
    public_api = create_public_api(cfg, repo)
    application.mount("/api/v1", public_api, name="public-api-v1")
    application.state.public_api = public_api
    if repo.resolve_delta_path("silver", "gempa_tervalidasi") is not None:
        # Panaskan cache di latar belakang supaya request pertama dari portal tidak melewati batas 8 detik.
        threading.Thread(target=_warm_public_api, args=(public_api,), daemon=True).start()

    # Mount static assets:
    # 1) /static untuk kompatibilitas path eksplisit
    # 2) / (html=True) setelah semua route /api/* agar ./css, ./js, ./vendor, ./data, dan /
    #    bekerja identik baik lewat FastAPI, Nginx sub-path /pabd-kel2/, maupun pure static site.
    if cfg.static_dir.is_dir():
        application.mount(
            "/static",
            StaticFiles(directory=str(cfg.static_dir)),
            name="static",
        )
        application.mount(
            "/",
            StaticFiles(directory=str(cfg.static_dir), html=True),
            name="frontend",
        )

    return application


app = create_app()
