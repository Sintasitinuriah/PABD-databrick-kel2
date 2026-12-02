"""API publik /api/v1 untuk portal Gempa NTT (frontend Astro).

Modul ini adalah adapter: ia membaca tabel Delta yang sudah dibangun pipeline Medallion
(silver.gempa_tervalidasi dan tabel Gold) lalu menyajikannya sesuai kontrak
Gempa-NTT/docs/openapi.json. Endpoint lama /api/* tidak berubah.

Aturan kontrak yang penting:
- Waktu selalu RFC 3339 UTC berakhiran Z. Filter tanggal memakai kalender WITA (NTT)
  atau WIB (Indonesia).
- Error berbentuk {"code": ..., "message": ...} dengan HTTP 400 (filter tidak valid),
  404 (kejadian tidak ada), atau 503 (sumber data belum tersedia).
- ID kejadian stabil dan hanya memakai karakter [A-Za-z0-9._~-].

Sub-aplikasi ini memakai Starlette (sudah terpasang sebagai dependensi FastAPI) agar format
error 400 persis mengikuti kontrak tanpa menimpa handler validasi FastAPI milik endpoint lama.
"""
from __future__ import annotations

import datetime as dt
import json
import math
import re
import threading
import time
from collections import Counter
from pathlib import Path
from typing import Any, Callable

from starlette.applications import Starlette
from starlette.requests import Request
from starlette.responses import JSONResponse, Response
from starlette.routing import Route

from app.config import Settings
from app.delta_reader import BBOX_ID, LakehouseRepository, _to_float, _to_int

UTC = dt.timezone.utc
# Offset tetap tanpa daylight saving: WITA = UTC+08:00, WIB = UTC+07:00.
SCOPE_OFFSET = {"ntt": dt.timedelta(hours=8), "id": dt.timedelta(hours=7)}
# Sama dengan NTT_BOUNDS di frontend (src/lib/gempa.js) agar inNtt konsisten dengan feed cadangan.
NTT_BOUNDS = ((-11.2, 118.9), (-8.0, 125.3))
SOURCES = ("BMKG", "USGS")
STABLE_ID = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._~-]{0,127}$")
ISO_DATE = re.compile(r"^\d{4}-\d{2}-\d{2}$")
MIN_DAY, MAX_DAY = "1900-01-01", "2100-12-31"
CSV_COLUMNS = ["dataset", "id", "waktu_utc", "lintang", "bujur", "magnitudo", "kedalaman_km", "wilayah", "sumber"]
CSV_FORMULA = re.compile(r"^[\s\x00-\x1f]*[=+\-@]")

# Laporan lapangan (laporan_edge) dan populasi wilayah di repo ini SINTETIS (lihat data/MANIFEST.json).
# Karena itu status laporan dilaporkan sebagai "simulation": frontend publik tidak akan menampilkan
# angka dampak sebagai data terverifikasi. Ganti ke "verified" hanya bila Gold dibangun dari laporan resmi.
REPORT_STATUS = "simulation"


class ApiError(Exception):
    def __init__(self, status: int, code: str, message: str) -> None:
        super().__init__(message)
        self.status = status
        self.code = code
        self.message = message


# ----------------------------------------------------------------------------
# Waktu dan normalisasi kejadian
# ----------------------------------------------------------------------------
def parse_utc(value: Any) -> dt.datetime | None:
    if value is None or value == "":
        return None
    if isinstance(value, dt.datetime):
        moment = value
    else:
        text = str(value).strip()
        if text.endswith("Z") or text.endswith("z"):
            text = text[:-1] + "+00:00"
        try:
            moment = dt.datetime.fromisoformat(text.replace(" ", "T", 1))
        except ValueError:
            return None
    if moment.tzinfo is None:
        # Spark menyimpan timestamp Delta dalam UTC; nilai tanpa zona dianggap UTC.
        moment = moment.replace(tzinfo=UTC)
    return moment.astimezone(UTC)


def iso_z(moment: dt.datetime) -> str:
    moment = moment.astimezone(UTC)
    return f"{moment:%Y-%m-%dT%H:%M:%S}.{moment.microsecond // 1000:03d}Z"


def local_day(moment: dt.datetime, scope: str) -> str:
    return (moment.astimezone(UTC) + SCOPE_OFFSET[scope]).date().isoformat()


def add_days(day: str, amount: int) -> str:
    return (dt.date.fromisoformat(day) + dt.timedelta(days=amount)).isoformat()


def in_ntt(lat: float, lon: float) -> bool:
    (south, west), (north, east) = NTT_BOUNDS
    return south <= lat <= north and west <= lon <= east


def stable_id(raw: str, source: str, moment: dt.datetime) -> str:
    if source == "BMKG":
        # ID Silver BMKG berbentuk "BMKG-2026-11-10T23:05:21+00:00" (berisi ':' dan '+').
        return "bmkg-" + moment.strftime("%Y%m%dT%H%M%SZ")
    if STABLE_ID.match(raw):
        return raw
    cleaned = re.sub(r"[^A-Za-z0-9._~-]", "-", raw).lstrip("._~-")[:128]
    return cleaned or "evt-" + moment.strftime("%Y%m%dT%H%M%SZ")


def normalize_event(row: dict[str, Any], bulletins: dict[str, str] | None = None) -> dict[str, Any] | None:
    """Ubah baris kanonik Silver (event_id, sumber, waktu_utc, lat, lon, ...) menjadi Earthquake kontrak."""
    source = str(row.get("sumber") or "").upper()
    if source not in SOURCES:
        return None
    moment = parse_utc(row.get("waktu_utc"))
    lat = _to_float(row.get("lat"))
    lon = _to_float(row.get("lon"))
    mag = _to_float(row.get("magnitudo"))
    if moment is None or lat is None or lon is None or mag is None:
        return None
    if not (-90 <= lat <= 90 and -180 <= lon <= 180 and -2 <= mag <= 10):
        return None
    depth = _to_float(row.get("kedalaman_km"))
    if depth is not None:
        depth = max(0.0, depth)  # USGS bisa memberi kedalaman sedikit negatif (di atas datum).
    occurred = iso_z(moment)
    region = str(row.get("wilayah_teks") or "").strip() or "Indonesia"
    event: dict[str, Any] = {
        "id": stable_id(str(row.get("event_id") or ""), source, moment),
        "occurredAt": occurred,
        "latitude": lat,
        "longitude": lon,
        "magnitude": mag,
        "depthKm": depth,
        "region": region,
        "source": source,
        "inNtt": in_ntt(lat, lon),
    }
    if source == "BMKG" and bulletins and bulletins.get(occurred):
        event["bulletin"] = {"statement": bulletins[occurred]}
    # Kolom bantu internal (diawali "_") untuk filter cepat; dibuang sebelum dikirim.
    event["_day"] = {scope: local_day(moment, scope) for scope in SCOPE_OFFSET}
    event["_region_key"] = region.casefold()
    return event


def public(event: dict[str, Any]) -> dict[str, Any]:
    return {k: v for k, v in event.items() if not k.startswith("_")}


def sort_events(events: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """Terbaru dahulu; id menaik sebagai penentu bila waktunya sama."""
    events = sorted(events, key=lambda e: e["id"])
    return sorted(events, key=lambda e: e["occurredAt"], reverse=True)


def read_bulletins(path: Path) -> dict[str, str]:
    """Keterangan resmi BMKG (Potensi · Dirasakan) dari data/derived/bmkg_events.jsonl bila ada."""
    found: dict[str, str] = {}
    if not path.is_file():
        return found
    for line in path.read_text(encoding="utf-8", errors="replace").splitlines():
        try:
            raw = json.loads(line)
        except json.JSONDecodeError:
            continue
        if not isinstance(raw, dict):
            continue
        moment = parse_utc(raw.get("DateTime"))
        parts = [str(raw.get(k) or "").strip() for k in ("Potensi", "Dirasakan")]
        statement = " · ".join(p for p in parts if p and p != "-")
        if moment is not None and statement:
            found.setdefault(iso_z(moment), statement)
    return found


# ----------------------------------------------------------------------------
# Validasi query (cermin FilterQuery di frontend src/lib/schema.js)
# ----------------------------------------------------------------------------
def _bad(message: str) -> ApiError:
    return ApiError(400, "invalid_filter", message)


def _param(query: Any, name: str) -> str | None:
    value = query.get(name)
    if value is None:
        return None
    value = value.strip()
    return value or None


def _valid_day(value: str) -> bool:
    if not ISO_DATE.match(value) or not (MIN_DAY <= value <= MAX_DAY):
        return False
    try:
        dt.date.fromisoformat(value)
    except ValueError:
        return False
    return True


def parse_period(query: Any, scope: str, now: dt.datetime) -> tuple[str, str]:
    raw_from, raw_to = _param(query, "from"), _param(query, "to")
    for name, value in (("from", raw_from), ("to", raw_to)):
        if value is not None and not _valid_day(value):
            raise _bad(f"Parameter {name} harus berupa tanggal YYYY-MM-DD.")
    to = raw_to or local_day(now, scope)
    start = raw_from or max(add_days(to, -29), MIN_DAY)
    if start > to:
        raise _bad("Tanggal awal tidak boleh setelah tanggal akhir.")
    return start, to


def parse_filters(query: Any, now: dt.datetime) -> dict[str, Any]:
    scope = _param(query, "scope") or "ntt"
    if scope not in SCOPE_OFFSET:
        raise _bad("Parameter scope harus ntt atau id.")
    start, to = parse_period(query, scope, now)
    filters: dict[str, Any] = {"scope": scope, "from": start, "to": to}
    minimum = _param(query, "minMagnitude")
    if minimum is not None:
        number = _to_float(minimum)
        if number is None or not 0 <= number <= 10:
            raise _bad("Parameter minMagnitude harus angka 0 sampai 10.")
        filters["minMagnitude"] = number
    source = _param(query, "source")
    if source is not None:
        if source not in SOURCES:
            raise _bad("Parameter source harus BMKG atau USGS.")
        filters["source"] = source
    q = _param(query, "q")
    if q is not None:
        if len(q) > 100:
            raise _bad("Parameter q maksimal 100 karakter.")
        filters["q"] = q
    return filters


def parse_int(query: Any, name: str, default: int | None, low: int, high: int | None = None) -> int:
    raw = _param(query, name)
    if raw is None:
        if default is None:
            raise _bad(f"Parameter {name} wajib diisi.")
        return default
    if not re.fullmatch(r"[+-]?\d+", raw):
        raise _bad(f"Parameter {name} harus bilangan bulat.")
    value = int(raw)
    if value < low or (high is not None and value > high):
        limit = f"{low} sampai {high}" if high is not None else f"minimal {low}"
        raise _bad(f"Parameter {name} harus {limit}.")
    return value


def parse_bbox(query: Any) -> tuple[float, float, float, float]:
    raw = _param(query, "bbox")
    if raw is None:
        raise _bad("Parameter bbox wajib diisi (west,south,east,north).")
    parts = raw.split(",")
    values = [_to_float(p) for p in parts]
    if len(parts) != 4 or any(v is None for v in values):
        raise _bad("Parameter bbox harus berisi empat angka: west,south,east,north.")
    west, south, east, north = values  # type: ignore[misc]
    if not (-180 <= west <= east <= 180 and -90 <= south <= north <= 90):
        raise _bad("Parameter bbox berada di luar rentang WGS84 atau urutannya terbalik.")
    return west, south, east, north


# ----------------------------------------------------------------------------
# Komputasi respons (cermin logika demo/fallback di frontend)
# ----------------------------------------------------------------------------
def filter_events(events: list[dict[str, Any]], f: dict[str, Any]) -> list[dict[str, Any]]:
    scope, start, to = f["scope"], f["from"], f["to"]
    minimum, source = f.get("minMagnitude"), f.get("source")
    q = f["q"].casefold() if f.get("q") else None
    out = []
    for e in events:
        if scope == "ntt" and not e["inNtt"]:
            continue
        if minimum is not None and e["magnitude"] < minimum:
            continue
        if source and e["source"] != source:
            continue
        if q and q not in e["_region_key"]:
            continue
        day = e["_day"][scope]
        if start <= day <= to:
            out.append(e)
    return out


def summarize(events: list[dict[str, Any]]) -> dict[str, Any]:
    depths = [e["depthKm"] for e in events if e["depthKm"] is not None]
    return {
        "eventCount": len(events),
        "maxMagnitude": max((e["magnitude"] for e in events), default=None),
        "averageDepthKm": (sum(depths) / len(depths)) if depths else None,
    }


def build_map(events: list[dict[str, Any]], bbox: tuple[float, float, float, float], zoom: int) -> dict[str, Any]:
    west, south, east, north = bbox
    visible = [e for e in events if south <= e["latitude"] <= north and west <= e["longitude"] <= east]
    recent = [public(e) for e in visible[:50]]
    if zoom >= 8:
        return {"points": [public(e) for e in visible[:500]], "clusters": [], "recent": recent, "total": len(visible)}
    resolution = 360 / 2 ** (zoom + 3)
    grid: dict[str, list[dict[str, Any]]] = {}
    for e in visible:
        cell = f"{math.floor(e['latitude'] / resolution)}_{math.floor(e['longitude'] / resolution)}"
        grid.setdefault(cell, []).append(e)
    points, clusters = [], []
    for cell, group in grid.items():
        if len(group) == 1:
            points.append(public(group[0]))
        else:
            lat = sum(e["latitude"] for e in group) / len(group)
            lon = sum(e["longitude"] for e in group) / len(group)
            clusters.append({"id": f"cell-{cell}", "center": [lat, lon], "count": len(group)})
    return {"points": points[:500], "clusters": clusters[:500], "recent": recent, "total": len(visible)}


def build_trend(events: list[dict[str, Any]], f: dict[str, Any]) -> tuple[str, list[dict[str, Any]]]:
    start, to, scope = f["from"], f["to"], f["scope"]
    days = 1 + (dt.date.fromisoformat(to) - dt.date.fromisoformat(start)).days
    bucket = "day" if days <= 31 else "week" if days <= 180 else "month"
    per_day = Counter(e["_day"][scope] for e in events)
    trend = []
    cursor = start
    while cursor <= to:
        if bucket == "month":
            d = dt.date.fromisoformat(cursor)
            next_month = dt.date(d.year + (d.month == 12), d.month % 12 + 1, 1)
            end = (next_month - dt.timedelta(days=1)).isoformat()
        else:
            end = add_days(cursor, 6 if bucket == "week" else 0)
        until = min(end, to)
        count = sum(n for day, n in per_day.items() if cursor <= day <= until)
        trend.append({"from": cursor, "to": until, "count": count})
        cursor = add_days(until, 1)
    return bucket, trend


def _js_text(value: Any) -> str:
    if value is None:
        return ""
    if isinstance(value, bool):
        return "true" if value else "false"
    if isinstance(value, float) and value.is_integer():
        return str(int(value))
    return str(value)


def build_csv(events: list[dict[str, Any]]) -> str:
    def quote(value: Any) -> str:
        text = _js_text(value)
        if isinstance(value, str) and CSV_FORMULA.match(text):
            text = "'" + text
        return '"' + text.replace('"', '""') + '"'

    rows = [
        ",".join(quote(v) for v in (
            "TERVERIFIKASI", e["id"], e["occurredAt"], e["latitude"], e["longitude"],
            e["magnitude"], e["depthKm"], e["region"], e["source"],
        ))
        for e in events
    ]
    return "﻿" + "\r\n".join([",".join(CSV_COLUMNS), *rows])


# ----------------------------------------------------------------------------
# Penyimpanan kejadian dengan cache berbasis versi Delta
# ----------------------------------------------------------------------------
class EarthquakeStore:
    """Memuat silver.gempa_tervalidasi sekali, lalu memakai ulang sampai ada commit Delta baru."""

    def __init__(self, repo: LakehouseRepository, settings: Settings, fallback_ttl: float = 300.0) -> None:
        self.repo = repo
        self.settings = settings
        self.fallback_ttl = fallback_ttl
        self._lock = threading.Lock()
        self._signature: Any = None
        self._loaded_at = 0.0
        self._data: dict[str, Any] | None = None

    def _delta_path(self) -> Path | None:
        return self.repo.resolve_delta_path("silver", "gempa_tervalidasi")

    def _bulletin_path(self) -> Path:
        return self.settings.data_dir / "derived" / "bmkg_events.jsonl"

    @staticmethod
    def _mtime(path: Path) -> float | None:
        try:
            return path.stat().st_mtime
        except OSError:
            return None

    def _signature_now(self, delta_path: Path | None) -> Any:
        bulletin = self._mtime(self._bulletin_path())
        if delta_path is None:
            return ("files", bulletin)
        commits = sorted((delta_path / "_delta_log").glob("*.json"))
        last = commits[-1] if commits else None
        return ("delta", last.name if last else None, self._mtime(last) if last else None, bulletin)

    @staticmethod
    def _commit_time(delta_path: Path) -> dt.datetime | None:
        commits = sorted((delta_path / "_delta_log").glob("*.json"))
        if not commits:
            return None
        last = commits[-1]
        try:
            for line in last.read_text(encoding="utf-8").splitlines():
                info = json.loads(line).get("commitInfo")
                if info and info.get("timestamp"):
                    return dt.datetime.fromtimestamp(int(info["timestamp"]) / 1000, tz=UTC)
        except (OSError, ValueError, json.JSONDecodeError):
            pass
        return dt.datetime.fromtimestamp(last.stat().st_mtime, tz=UTC)

    def _load(self, delta_path: Path | None) -> dict[str, Any]:
        bulletins = read_bulletins(self._bulletin_path())
        if delta_path is not None:
            rows = self.repo._read_delta_rows(delta_path)
            # Format kanonik Silver; batasi ke cakupan Indonesia seperti endpoint lama.
            raw = [r for r in rows if self.repo._in_bbox(_to_float(r.get("lat")), _to_float(r.get("lon")), BBOX_ID)]
            label = "Delta Lake silver.gempa_tervalidasi (BMKG + USGS)"
            updated = self._commit_time(delta_path)
            partial = False
        else:
            raw, files = self.repo._load_earthquakes_from_data_files()
            if not raw:
                raise ApiError(503, "data_unavailable", "Tabel Delta silver.gempa_tervalidasi belum tersedia.")
            label = f"Berkas mentah {files} (tabel Delta belum tersedia)"
            stamps = [m for m in (self._mtime(self.settings.data_dir / "usgs_indonesia.csv"),
                                  self._mtime(self._bulletin_path())) if m]
            updated = dt.datetime.fromtimestamp(max(stamps), tz=UTC) if stamps else None
            partial = True  # Fallback hanya memuat USGS 2024+ dan feed BMKG terbaru.

        seen: set[str] = set()
        events = []
        for row in raw:
            event = normalize_event(row, bulletins)
            if event is None or event["id"] in seen:
                continue
            seen.add(event["id"])
            events.append(event)
        events = sort_events(events)
        return {
            "events": events,
            "by_id": {e["id"]: e for e in events},
            "label": label,
            "updatedAt": iso_z(updated) if updated else None,
            "partial": partial,
        }

    def get(self) -> dict[str, Any]:
        delta_path = self._delta_path()
        signature = self._signature_now(delta_path)
        fresh = self._data is not None and self._signature == signature and (
            delta_path is not None or time.monotonic() - self._loaded_at < self.fallback_ttl
        )
        if fresh:
            return self._data  # type: ignore[return-value]
        with self._lock:
            if self._data is not None and self._signature == signature and delta_path is not None:
                return self._data
            try:
                data = self._load(delta_path)
            except ApiError:
                raise
            except Exception as exc:  # noqa: BLE001 - kegagalan baca Delta jadi 503, bukan 500
                raise ApiError(503, "data_unavailable", f"Gagal membaca data gempa: {type(exc).__name__}.") from exc
            self._data, self._signature, self._loaded_at = data, signature, time.monotonic()
            return data


def meta(data: dict[str, Any], period: dict[str, str] | None) -> dict[str, Any]:
    return {
        "dataset": "verified",
        "coverage": "historical",
        "sourceLabel": data["label"],
        "updatedAt": data["updatedAt"],
        "partial": data["partial"],
        "period": period,
    }


# ----------------------------------------------------------------------------
# Rekap dampak dari tabel Gold
# ----------------------------------------------------------------------------
def _days_overlap(a_from: str, a_to: str, b_from: str, b_to: str) -> bool:
    return a_from <= b_to and b_from <= a_to


def _region_id(value: Any) -> str | None:
    text = str(value or "").strip()
    return text if STABLE_ID.match(text) else None


def build_impact(
    gold: dict[str, list[dict[str, Any]]],
    *,
    period: dict[str, str],
    region_id: str | None,
    report_window: tuple[str, str] | None,
    synthetic_population: set[str],
    reports_available: bool,
) -> dict[str, Any]:
    prioritas = gold.get("prioritas_area") or []
    names = {}
    for row in prioritas:
        rid = _region_id(row.get("wilayah_id"))
        name = str(row.get("nama_wilayah") or "").strip()
        if rid and name:
            names[rid] = name
    regions = [{"id": rid, "name": name} for rid, name in sorted(names.items(), key=lambda kv: kv[1])]

    in_period = report_window is None or _days_overlap(period["from"], period["to"], *report_window)

    def selected(row: dict[str, Any]) -> bool:
        rid = _region_id(row.get("wilayah_id"))
        return bool(rid and rid in names and in_period and (region_id is None or rid == region_id))

    priorities = [
        {
            "regionId": str(row["wilayah_id"]),
            "region": names[str(row["wilayah_id"])],
            "eventCount": max(0, _to_int(row.get("jumlah_gempa"))),
            "population": None if str(row["wilayah_id"]) in synthetic_population or row.get("populasi") is None
            else max(0, _to_int(row.get("populasi"))),
            "priorityScore": None if _to_float(row.get("skor_prioritas")) is None
            else max(0.0, _to_float(row.get("skor_prioritas"))),  # type: ignore[arg-type]
        }
        for row in prioritas if selected(row)
    ]
    facilities = [
        {
            "regionId": str(row["wilayah_id"]),
            "region": names[str(row["wilayah_id"])],
            "facilityType": str(row.get("jenis_fasilitas") or "lainnya"),
            "blocked": max(0, _to_int(row.get("akses_putus"))),
            "limited": max(0, _to_int(row.get("akses_terbatas"))),
            "accessible": max(0, _to_int(row.get("akses_lancar"))),
        }
        for row in (gold.get("status_akses_fasilitas") or []) if selected(row)
    ]
    needs = [
        {
            "regionId": str(row["wilayah_id"]),
            "region": names[str(row["wilayah_id"])],
            "need": str(row.get("kebutuhan_utama") or "lainnya"),
            "reportCount": max(0, _to_int(row.get("jumlah_laporan"))),
            "peopleAffected": None if row.get("jiwa_terdampak") is None else max(0, _to_int(row.get("jiwa_terdampak"))),
        }
        for row in (gold.get("rekap_bantuan") or []) if selected(row)
    ]
    if not reports_available:
        reports = {"status": "unavailable", "count": None}
    else:
        count = sum(n["reportCount"] for n in needs)
        reports = {"status": REPORT_STATUS if count else "none", "count": count}
    return {
        "reports": reports,
        "regions": regions,
        "priorities": priorities,
        "facilities": facilities,
        "needs": needs,
    }


class ImpactSource:
    """Membaca Gold lewat LakehouseRepository (Delta → snapshot → bukti) plus konteks laporan."""

    def __init__(self, repo: LakehouseRepository) -> None:
        self.repo = repo

    def _rows(self, layer: str, name: str) -> list[dict[str, Any]] | None:
        path = self.repo.resolve_delta_path(layer, name)
        if path is None:
            return None
        try:
            return self.repo._read_delta_rows(path)
        except Exception:  # noqa: BLE001
            return None

    def load(self) -> dict[str, Any]:
        try:
            snapshot = self.repo.load_snapshot()
        except Exception as exc:  # noqa: BLE001
            raise ApiError(503, "data_unavailable", f"Gagal membaca tabel Gold: {type(exc).__name__}.") from exc
        gold = snapshot.get("gold") or {}
        snap_meta = snapshot.get("meta") or {}
        if not gold.get("prioritas_area"):
            raise ApiError(503, "data_unavailable", "Tabel Gold prioritas_area belum tersedia.")
        from_delta = snap_meta.get("data_source") == "delta"

        window = None
        reports = self._rows("silver", "laporan_edge_aktif") if from_delta else None
        if reports:
            days = sorted(local_day(m, "ntt") for m in (parse_utc(r.get("event_time")) for r in reports) if m)
            if days:
                window = (days[0], days[-1])

        synthetic: set[str] = set()
        for row in self._rows("bronze", "ref_wilayah") or []:
            if str(row.get("populasi_sintetis") or "").strip().lower() in ("true", "1", "ya"):
                synthetic.add(str(row.get("wilayah_id") or ""))

        generated = parse_utc(snap_meta.get("generated_at"))
        return {
            "gold": gold,
            "window": window,
            "synthetic_population": synthetic,
            "reports_available": from_delta,
            "label": "Delta Lake Gold (prioritas_area, status_akses_fasilitas, rekap_bantuan)" if from_delta
            else str(snap_meta.get("data_source_label") or "Ringkasan Gold"),
            "updatedAt": iso_z(generated) if generated else None,
            "partial": not from_delta,
        }


# ----------------------------------------------------------------------------
# Sub-aplikasi ASGI
# ----------------------------------------------------------------------------
def _json(body: Any, status: int = 200) -> JSONResponse:
    return JSONResponse(body, status_code=status, headers={"Cache-Control": "no-store"})


def create_public_api(
    settings: Settings,
    repo: LakehouseRepository,
    clock: Callable[[], dt.datetime] | None = None,
) -> Starlette:
    store = EarthquakeStore(repo, settings)
    impact_source = ImpactSource(repo)
    now = clock or (lambda: dt.datetime.now(UTC))

    def handler(build: Callable[[Request], Response | dict[str, Any]]):
        async def endpoint(request: Request) -> Response:
            try:
                result = build(request)
            except ApiError as err:
                return _json({"code": err.code, "message": err.message}, err.status)
            return result if isinstance(result, Response) else _json(result)
        return endpoint

    def filtered(request: Request) -> tuple[dict[str, Any], dict[str, Any], list[dict[str, Any]]]:
        f = parse_filters(request.query_params, now())
        data = store.get()
        return f, data, filter_events(data["events"], f)

    def period_of(f: dict[str, Any]) -> dict[str, str]:
        return {"from": f["from"], "to": f["to"]}

    def overview(request: Request) -> dict[str, Any]:
        f, data, events = filtered(request)
        return {"meta": meta(data, period_of(f)), "summary": summarize(events), "recent": [public(e) for e in events[:8]]}

    def catalog(request: Request) -> dict[str, Any]:
        page = parse_int(request.query_params, "page", 1, 1)
        size = parse_int(request.query_params, "pageSize", 12, 1, 100)
        f, data, events = filtered(request)
        items = events[(page - 1) * size: page * size]
        return {"meta": meta(data, period_of(f)), "items": [public(e) for e in items],
                "total": len(events), "page": page, "pageSize": size}

    def detail(request: Request) -> dict[str, Any]:
        event_id = request.path_params["id"]
        if not STABLE_ID.match(event_id):
            raise _bad("Format ID kejadian tidak valid.")
        data = store.get()
        event = data["by_id"].get(event_id)
        if event is None:
            raise ApiError(404, "not_found", "Kejadian tidak ditemukan.")
        return {"meta": meta(data, None), "item": public(event)}

    def map_view(request: Request) -> dict[str, Any]:
        bbox = parse_bbox(request.query_params)
        zoom = parse_int(request.query_params, "zoom", None, 3, 12)
        f, data, events = filtered(request)
        return {"meta": meta(data, period_of(f)), **build_map(events, bbox, zoom)}

    def statistics(request: Request) -> dict[str, Any]:
        f, data, events = filtered(request)
        bucket, trend = build_trend(events, f)
        return {"meta": meta(data, period_of(f)), "bucket": bucket, "trend": trend,
                "samples": [public(e) for e in events[:250]]}

    def export(request: Request) -> Response:
        f, _data, events = filtered(request)
        filename = f"gempa-{f['scope']}-{f['from']}-{f['to']}.csv"
        return Response(
            build_csv(events).encode("utf-8"),
            media_type="text/csv; charset=utf-8",
            headers={"Content-Disposition": f'attachment; filename="{filename}"', "Cache-Control": "no-store"},
        )

    def impact(request: Request) -> dict[str, Any]:
        start, to = parse_period(request.query_params, "ntt", now())
        region_id = _param(request.query_params, "regionId")
        if region_id is not None and len(region_id) > 128:
            raise _bad("Parameter regionId maksimal 128 karakter.")
        source = impact_source.load()
        period = {"from": start, "to": to}
        body = build_impact(
            source["gold"], period=period, region_id=region_id, report_window=source["window"],
            synthetic_population=source["synthetic_population"], reports_available=source["reports_available"],
        )
        return {"meta": {
            "dataset": "verified", "coverage": "historical", "sourceLabel": source["label"],
            "updatedAt": source["updatedAt"], "partial": source["partial"], "period": period,
        }, **body}

    routes = [
        Route("/overview", handler(overview), methods=["GET"]),
        Route("/earthquakes", handler(catalog), methods=["GET"]),
        # Rute statis didaftarkan sebelum /earthquakes/{id} agar tidak tertangkap sebagai ID.
        Route("/earthquakes/map", handler(map_view), methods=["GET"]),
        Route("/earthquakes/statistics", handler(statistics), methods=["GET"]),
        Route("/earthquakes/export", handler(export), methods=["GET"]),
        Route("/earthquakes/{id}", handler(detail), methods=["GET"]),
        Route("/impact", handler(impact), methods=["GET"]),
    ]

    async def not_found(request: Request, exc: Exception) -> Response:
        return _json({"code": "not_found", "message": "Endpoint tidak ditemukan."}, 404)

    async def not_allowed(request: Request, exc: Exception) -> Response:
        return _json({"code": "method_not_allowed", "message": "Hanya metode GET yang didukung."}, 405)

    application = Starlette(routes=routes, exception_handlers={404: not_found, 405: not_allowed})
    application.state.store = store
    return application
