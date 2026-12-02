"""Pengujian API publik /api/v1 (adapter untuk portal Gempa NTT).

Tes ini tidak memerlukan Spark, deltalake, maupun httpx: pembacaan Delta diganti data uji,
dan sub-aplikasi dipanggil langsung lewat ASGI. Tes integrasi dengan create_app() dijalankan
bila FastAPI terpasang (misalnya di dalam image serving).
"""
from __future__ import annotations

import asyncio
import datetime as dt
import json
import re
import sys
import tempfile
import unittest
from pathlib import Path
from typing import Any
from urllib.parse import urlencode

SERVING_DIR = Path(__file__).resolve().parent.parent
REPO_ROOT = SERVING_DIR.parent
sys.path.insert(0, str(SERVING_DIR))

from app.config import Settings  # noqa: E402
from app.delta_reader import LakehouseRepository  # noqa: E402
from app import public_api as api  # noqa: E402

UTC = dt.timezone.utc
NOW = dt.datetime(2026, 11, 20, 3, 0, tzinfo=UTC)  # 20 Nov 2026 11:00 WITA
ISO_Z = re.compile(r"^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}\.\d{3}Z$")
STABLE_ID = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._~-]{0,127}$")

SILVER_ROWS = [
    # BMKG: ID Silver berisi ':' dan '+', harus diubah menjadi ID stabil.
    {"event_id": "BMKG-2026-11-18T16:30:00+00:00", "sumber": "BMKG",
     "waktu_utc": dt.datetime(2026, 11, 18, 16, 30, tzinfo=UTC), "lat": -8.40, "lon": 124.90,
     "kedalaman_km": 10.0, "magnitudo": 5.1, "wilayah_teks": "Pusat gempa di laut 20 km BaratLaut Alor"},
    # USGS di NTT, waktu 15:30 UTC = 23:30 WITA tanggal 17.
    {"event_id": "us7000ntt1", "sumber": "USGS", "waktu_utc": "2026-11-17T15:30:00.250Z",
     "lat": -10.30, "lon": 123.60, "kedalaman_km": -0.4, "magnitudo": 4.2, "wilayah_teks": "south of Kupang"},
    # USGS 16:30 UTC tanggal 17 = 00:30 WITA tanggal 18 (uji batas hari lokal).
    {"event_id": "us7000ntt2", "sumber": "USGS", "waktu_utc": "2026-11-17T16:30:00",
     "lat": -8.60, "lon": 122.20, "kedalaman_km": None, "magnitudo": 3.6, "wilayah_teks": "Flores Sea"},
    # Di luar NTT (Jawa Barat).
    {"event_id": "us7000jabar", "sumber": "USGS", "waktu_utc": "2026-11-19T02:00:00Z",
     "lat": -7.80, "lon": 106.30, "kedalaman_km": 35.0, "magnitudo": 4.8, "wilayah_teks": "Sukabumi, Indonesia"},
    # Kejadian lama (Agustus) untuk uji bucket bulanan.
    {"event_id": "us6000old", "sumber": "USGS", "waktu_utc": "2026-08-02T10:00:00Z",
     "lat": -9.90, "lon": 119.90, "kedalaman_km": 60.0, "magnitudo": 5.6, "wilayah_teks": "Sumba region"},
    # Baris yang harus dibuang: sumber tak dikenal dan koordinat kosong.
    {"event_id": "x-1", "sumber": "EMSC", "waktu_utc": "2026-11-19T02:00:00Z", "lat": -9.0, "lon": 123.0,
     "kedalaman_km": 5.0, "magnitudo": 4.0, "wilayah_teks": "x"},
    {"event_id": "x-2", "sumber": "USGS", "waktu_utc": "2026-11-19T02:00:00Z", "lat": None, "lon": 123.0,
     "kedalaman_km": 5.0, "magnitudo": 4.0, "wilayah_teks": "x"},
]

GOLD = {
    "prioritas_area": [
        {"wilayah_id": "NTT-01", "nama_wilayah": "Kota Kupang", "jumlah_gempa": 2, "populasi": 420000,
         "skor_prioritas": 152.29},
        {"wilayah_id": "NTT-13", "nama_wilayah": "Alor", "jumlah_gempa": 1, "populasi": 210000,
         "skor_prioritas": 140.1},
    ],
    "status_akses_fasilitas": [
        {"wilayah_id": "NTT-01", "jenis_fasilitas": "puskesmas", "akses_putus": 1, "akses_terbatas": 2,
         "akses_lancar": 3},
        {"wilayah_id": "NTT-13", "jenis_fasilitas": "sekolah", "akses_putus": 0, "akses_terbatas": 1,
         "akses_lancar": 4},
    ],
    "rekap_bantuan": [
        {"wilayah_id": "NTT-01", "kebutuhan_utama": "air bersih", "jumlah_laporan": 4, "jiwa_terdampak": 900},
        {"wilayah_id": "NTT-13", "kebutuhan_utama": "tenda", "jumlah_laporan": 2, "jiwa_terdampak": 300},
    ],
}
REPORTS = [{"report_id": "RPT-0001", "event_time": "2026-11-11T08:00:00+00:00"},
           {"report_id": "RPT-0002", "event_time": "2026-11-11T02:00:00+00:00"}]
REF_WILAYAH = [{"wilayah_id": "NTT-01", "populasi_sintetis": "true"},
               {"wilayah_id": "NTT-13", "populasi_sintetis": "true"}]


class FakeRepo(LakehouseRepository):
    """Repository dengan struktur folder Delta asli, tetapi baris tabel dari data uji."""

    TABLES = {"gempa_tervalidasi": SILVER_ROWS, "laporan_edge_aktif": REPORTS, "ref_wilayah": REF_WILAYAH}

    def __init__(self, settings: Settings, data_source: str = "delta") -> None:
        super().__init__(settings)
        self.data_source = data_source
        self.reads = 0
        for layer, name in (("silver", "gempa_tervalidasi"), ("silver", "laporan_edge_aktif"),
                            ("bronze", "ref_wilayah")):
            log = settings.delta_root / layer / name / "_delta_log"
            log.mkdir(parents=True, exist_ok=True)
            (log / "00000000000000000000.json").write_text(
                json.dumps({"commitInfo": {"timestamp": 1763600000000, "operation": "WRITE"}}) + "\n")

    def _read_delta_rows(self, path: Path, version: int | None = None) -> list[dict[str, Any]]:
        self.reads += 1
        return [dict(r) for r in self.TABLES[path.name]]

    def load_snapshot(self, force_refresh: bool = False) -> dict[str, Any]:
        return {"meta": {"data_source": self.data_source, "data_source_label": "uji",
                         "generated_at": "2026-11-19T10:00:00+00:00"},
                "gold": GOLD}


def call(app: Any, path: str, params: dict[str, Any] | None = None, method: str = "GET") -> tuple[int, dict, bytes]:
    """Panggil aplikasi ASGI secara langsung tanpa httpx."""
    messages: list[dict[str, Any]] = []

    async def receive() -> dict[str, Any]:
        return {"type": "http.request", "body": b"", "more_body": False}

    async def send(message: dict[str, Any]) -> None:
        messages.append(message)

    scope = {
        "type": "http", "asgi": {"version": "3.0"}, "http_version": "1.1", "method": method,
        "scheme": "http", "path": path, "raw_path": path.encode(), "root_path": "",
        "query_string": urlencode(params or {}).encode(), "headers": [(b"host", b"testserver")],
        "client": ("127.0.0.1", 1234), "server": ("testserver", 80),
    }
    asyncio.run(app(scope, receive, send))
    start = next(m for m in messages if m["type"] == "http.response.start")
    body = b"".join(m.get("body", b"") for m in messages if m["type"] == "http.response.body")
    headers = {k.decode().lower(): v.decode() for k, v in start["headers"]}
    return start["status"], headers, body


class PublicApiTestCase(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        tmp = Path(self._tmp.name)
        self.settings = Settings(
            delta_root=tmp / "delta", bukti_dir=REPO_ROOT / "bukti", data_dir=tmp / "data",
            snapshot_path=tmp / "no_snapshot.json", static_dir=SERVING_DIR / "static",
            log_db_path=tmp / "monitoring.db", root_path="", cors_origins=["*"], cache_ttl_seconds=0,
        )
        self.repo = FakeRepo(self.settings)
        self.app = api.create_public_api(self.settings, self.repo, clock=lambda: NOW)

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def get(self, path: str, **params: Any) -> tuple[int, dict, Any]:
        status, headers, body = call(self.app, path, params)
        payload = json.loads(body) if headers.get("content-type", "").startswith("application/json") else body
        return status, headers, payload

    def assertEarthquake(self, item: dict[str, Any]) -> None:
        self.assertRegex(item["id"], STABLE_ID)
        self.assertRegex(item["occurredAt"], ISO_Z)
        self.assertIn(item["source"], ("BMKG", "USGS"))
        self.assertTrue(item["region"])
        self.assertIsInstance(item["inNtt"], bool)
        if item["depthKm"] is not None:
            self.assertGreaterEqual(item["depthKm"], 0)
        self.assertFalse(any(k.startswith("_") for k in item))

    def assertMeta(self, meta: dict[str, Any], period: dict[str, str] | None) -> None:
        self.assertEqual(meta["dataset"], "verified")
        self.assertEqual(meta["coverage"], "historical")
        self.assertTrue(meta["sourceLabel"])
        self.assertRegex(meta["updatedAt"], ISO_Z)
        self.assertIs(meta["partial"], False)
        self.assertEqual(meta["period"], period)


class TestNormalization(unittest.TestCase):
    def test_bmkg_id_time_and_local_days(self):
        event = api.normalize_event(SILVER_ROWS[0], {"2026-11-18T16:30:00.000Z": "Tidak berpotensi tsunami"})
        self.assertEqual(event["id"], "bmkg-20261118T163000Z")
        self.assertEqual(event["occurredAt"], "2026-11-18T16:30:00.000Z")
        self.assertEqual(event["_day"], {"ntt": "2026-11-19", "id": "2026-11-18"})  # 00:30 WITA, 23:30 WIB
        self.assertTrue(event["inNtt"])
        self.assertEqual(event["bulletin"], {"statement": "Tidak berpotensi tsunami"})

    def test_usgs_negative_depth_and_naive_time(self):
        self.assertEqual(api.normalize_event(SILVER_ROWS[1])["depthKm"], 0.0)
        naive = api.normalize_event(SILVER_ROWS[2])
        self.assertEqual(naive["occurredAt"], "2026-11-17T16:30:00.000Z")
        self.assertIsNone(naive["depthKm"])
        self.assertNotIn("bulletin", naive)

    def test_invalid_rows_are_dropped(self):
        self.assertIsNone(api.normalize_event(SILVER_ROWS[5]))
        self.assertIsNone(api.normalize_event(SILVER_ROWS[6]))

    def test_unsafe_ids_are_sanitized(self):
        moment = dt.datetime(2026, 1, 1, tzinfo=UTC)
        self.assertEqual(api.stable_id("ci 123/45", "USGS", moment), "ci-123-45")
        self.assertEqual(api.stable_id("", "USGS", moment), "evt-20260101T000000Z")

    def test_trend_buckets_are_contiguous(self):
        for start, to, bucket in (("2026-11-01", "2026-11-20", "day"),
                                  ("2026-09-01", "2026-11-20", "week"),
                                  ("2026-01-15", "2026-11-20", "month")):
            kind, trend = api.build_trend([], {"scope": "ntt", "from": start, "to": to})
            self.assertEqual(kind, bucket)
            self.assertEqual(trend[0]["from"], start)
            self.assertEqual(trend[-1]["to"], to)
            for a, b in zip(trend, trend[1:]):
                self.assertEqual(api.add_days(a["to"], 1), b["from"])
        _, months = api.build_trend([], {"scope": "ntt", "from": "2025-08-15", "to": "2026-03-10"})
        self.assertEqual([m["to"] for m in months][-4:], ["2025-12-31", "2026-01-31", "2026-02-28", "2026-03-10"])
        self.assertEqual(months[0], {"from": "2025-08-15", "to": "2025-08-31", "count": 0})

    def test_csv_escapes_formulas_and_quotes(self):
        event = api.normalize_event({**SILVER_ROWS[1], "wilayah_teks": '=HYPERLINK("x")'})
        text = api.build_csv([event])
        self.assertTrue(text.startswith("﻿dataset,id,waktu_utc,lintang,bujur,magnitudo,kedalaman_km,wilayah,sumber\r\n"))
        self.assertIn('"TERVERIFIKASI","us7000ntt1","2026-11-17T15:30:00.250Z","-10.3","123.6","4.2","0",', text)
        self.assertIn('"\'=HYPERLINK(""x"")"', text)


class TestEndpoints(PublicApiTestCase):
    def test_overview_defaults_to_last_30_days_in_ntt(self):
        status, _, body = self.get("/overview")
        self.assertEqual(status, 200)
        self.assertMeta(body["meta"], {"from": "2026-10-22", "to": "2026-11-20"})
        self.assertEqual(body["summary"]["eventCount"], 3)
        self.assertEqual(body["summary"]["maxMagnitude"], 5.1)
        self.assertAlmostEqual(body["summary"]["averageDepthKm"], 5.0)
        self.assertEqual([e["id"] for e in body["recent"]], ["bmkg-20261118T163000Z", "us7000ntt2", "us7000ntt1"])
        for item in body["recent"]:
            self.assertEarthquake(item)

    def test_filters_scope_days_magnitude_source_query(self):
        _, _, ind = self.get("/overview", scope="id")
        self.assertEqual(ind["summary"]["eventCount"], 4)
        # 18 Nov WITA memuat us7000ntt2 (00:30 WITA) tetapi tidak us7000ntt1 (23:30 WITA tgl 17).
        _, _, day = self.get("/overview", **{"from": "2026-11-18", "to": "2026-11-18"})
        self.assertEqual([e["id"] for e in day["recent"]], ["us7000ntt2"])
        _, _, strong = self.get("/overview", minMagnitude="5")
        self.assertEqual(strong["summary"]["eventCount"], 1)
        _, _, usgs = self.get("/overview", source="USGS")
        self.assertEqual(usgs["summary"]["eventCount"], 2)
        _, _, kupang = self.get("/overview", q="KUPANG")
        self.assertEqual([e["id"] for e in kupang["recent"]], ["us7000ntt1"])

    def test_catalog_pagination(self):
        status, _, body = self.get("/earthquakes", scope="id", page="2", pageSize="3")
        self.assertEqual(status, 200)
        self.assertEqual((body["total"], body["page"], body["pageSize"]), (4, 2, 3))
        self.assertEqual([e["id"] for e in body["items"]], ["us7000ntt1"])
        _, _, beyond = self.get("/earthquakes", page="9")
        self.assertEqual((beyond["items"], beyond["page"]), ([], 9))

    def test_detail_and_not_found(self):
        status, _, body = self.get("/earthquakes/bmkg-20261118T163000Z")
        self.assertEqual(status, 200)
        self.assertMeta(body["meta"], None)
        self.assertEqual(body["item"]["magnitude"], 5.1)
        status, _, err = self.get("/earthquakes/tidak-ada")
        self.assertEqual((status, err["code"]), (404, "not_found"))

    def test_map_points_and_clusters(self):
        status, _, near = self.get("/earthquakes/map", bbox="118.9,-11.2,125.3,-8", zoom="9")
        self.assertEqual(status, 200)
        self.assertEqual((near["total"], len(near["points"]), near["clusters"]), (3, 3, []))
        _, _, far = self.get("/earthquakes/map", scope="id", **{"from": "2026-08-01"},
                             bbox="94,-12,141,6", zoom="3")
        self.assertEqual(far["total"], 5)
        self.assertEqual(sum(c["count"] for c in far["clusters"]) + len(far["points"]), 5)
        for cluster in far["clusters"]:
            self.assertRegex(cluster["id"], STABLE_ID)
            self.assertGreaterEqual(cluster["count"], 2)
        self.assertEqual(len(far["recent"]), 5)

    def test_statistics(self):
        status, _, body = self.get("/earthquakes/statistics", **{"from": "2026-08-01"})
        self.assertEqual(status, 200)
        self.assertEqual(body["bucket"], "week")
        self.assertEqual(sum(t["count"] for t in body["trend"]), 4)
        self.assertEqual(len(body["samples"]), 4)

    def test_export_csv(self):
        status, headers, body = call(self.app, "/earthquakes/export", {"scope": "id"})
        self.assertEqual(status, 200)
        self.assertIn("text/csv", headers["content-type"])
        self.assertIn("attachment", headers["content-disposition"])
        lines = body.decode("utf-8").split("\r\n")
        self.assertEqual(len(lines), 5)

    def test_invalid_filters_return_400_contract_error(self):
        cases = [("/overview", {"scope": "jawa"}), ("/overview", {"from": "2026-13-01"}),
                 ("/overview", {"from": "2026-11-10", "to": "2026-11-01"}), ("/overview", {"minMagnitude": "11"}),
                 ("/overview", {"source": "EMSC"}), ("/overview", {"q": "x" * 101}),
                 ("/earthquakes", {"pageSize": "101"}), ("/earthquakes", {"page": "0"}),
                 ("/earthquakes/map", {"zoom": "9"}), ("/earthquakes/map", {"bbox": "1,2,3", "zoom": "9"}),
                 ("/earthquakes/map", {"bbox": "118,-11,125,-8", "zoom": "2"}),
                 ("/earthquakes/bad:id", {})]
        for path, params in cases:
            with self.subTest(path=path, params=params):
                status, _, body = self.get(path, **params)
                self.assertEqual(status, 400)
                self.assertEqual(set(body), {"code", "message"})

    def test_unknown_route_and_method(self):
        status, _, body = self.get("/tidak-ada")
        self.assertEqual((status, body["code"]), (404, "not_found"))
        status, _, _ = call(self.app, "/overview", method="POST")
        self.assertEqual(status, 405)
        status, _, _ = call(self.app, "/overview", method="HEAD")
        self.assertEqual(status, 200)

    def test_cache_reloads_only_after_new_delta_commit(self):
        self.get("/overview")
        self.get("/earthquakes")
        self.assertEqual(self.repo.reads, 1)
        log = self.settings.delta_root / "silver" / "gempa_tervalidasi" / "_delta_log"
        (log / "00000000000000000001.json").write_text(json.dumps({"commitInfo": {"timestamp": 1763700000000}}))
        _, _, body = self.get("/overview")
        self.assertEqual(self.repo.reads, 2)
        self.assertEqual(body["meta"]["updatedAt"], "2025-11-21T04:40:00.000Z")

    def test_impact_hides_synthetic_values_behind_simulation_status(self):
        status, _, body = self.get("/impact", **{"from": "2026-11-01", "to": "2026-11-20"})
        self.assertEqual(status, 200)
        self.assertEqual(body["meta"]["period"], {"from": "2026-11-01", "to": "2026-11-20"})
        self.assertEqual(body["reports"], {"status": "simulation", "count": 6})
        self.assertEqual(body["regions"], [{"id": "NTT-13", "name": "Alor"}, {"id": "NTT-01", "name": "Kota Kupang"}])
        self.assertEqual(len(body["priorities"]), 2)
        self.assertTrue(all(p["population"] is None for p in body["priorities"]))  # populasi sintetis
        self.assertEqual(body["facilities"][0], {"regionId": "NTT-01", "region": "Kota Kupang",
                                                 "facilityType": "puskesmas", "blocked": 1, "limited": 2,
                                                 "accessible": 3})

    def test_impact_region_and_period_filters(self):
        _, _, one = self.get("/impact", regionId="NTT-13", **{"from": "2026-11-01", "to": "2026-11-20"})
        self.assertEqual(one["reports"]["count"], 2)
        self.assertEqual({p["regionId"] for p in one["priorities"]}, {"NTT-13"})
        self.assertEqual(len(one["regions"]), 2)  # daftar filter tetap lengkap
        _, _, outside = self.get("/impact", **{"from": "2026-10-01", "to": "2026-10-31"})
        self.assertEqual(outside["reports"], {"status": "none", "count": 0})
        self.assertEqual((outside["priorities"], outside["facilities"], outside["needs"]), ([], [], []))
        status, _, _ = self.get("/impact", regionId="x" * 129)
        self.assertEqual(status, 400)

    def test_impact_without_live_delta_is_unavailable(self):
        repo = FakeRepo(self.settings, data_source="bukti")
        app = api.create_public_api(self.settings, repo, clock=lambda: NOW)
        status, _, body = call(app, "/impact")
        body = json.loads(body)
        self.assertEqual(status, 200)
        self.assertEqual(body["reports"], {"status": "unavailable", "count": None})
        self.assertIs(body["meta"]["partial"], True)


class TestFallbackWithoutDelta(unittest.TestCase):
    def test_raw_data_files_are_marked_partial(self):
        with tempfile.TemporaryDirectory() as tmp:
            settings = Settings(
                delta_root=Path(tmp) / "kosong", bukti_dir=REPO_ROOT / "bukti", data_dir=REPO_ROOT / "data",
                snapshot_path=Path(tmp) / "no.json", static_dir=SERVING_DIR / "static",
                log_db_path=Path(tmp) / "m.db", root_path="", cors_origins=["*"], cache_ttl_seconds=0,
            )
            app = api.create_public_api(settings, LakehouseRepository(settings), clock=lambda: NOW)
            status, _, body = call(app, "/earthquakes", {"scope": "id", "from": "2026-01-01"})
            body = json.loads(body)
            if not (REPO_ROOT / "data" / "derived" / "bmkg_events.jsonl").is_file():
                self.assertEqual(status, 503)
                return
            self.assertEqual(status, 200)
            self.assertIs(body["meta"]["partial"], True)
            self.assertGreater(body["total"], 0)
            ids = [e["id"] for e in body["items"]]
            self.assertEqual(len(ids), len(set(ids)))

    def test_no_data_at_all_returns_503(self):
        with tempfile.TemporaryDirectory() as tmp:
            settings = Settings(
                delta_root=Path(tmp) / "kosong", bukti_dir=Path(tmp), data_dir=Path(tmp),
                snapshot_path=Path(tmp) / "no.json", static_dir=SERVING_DIR / "static",
                log_db_path=Path(tmp) / "m.db", root_path="", cors_origins=["*"], cache_ttl_seconds=0,
            )
            app = api.create_public_api(settings, LakehouseRepository(settings), clock=lambda: NOW)
            status, _, body = call(app, "/overview")
            self.assertEqual((status, json.loads(body)["code"]), (503, "data_unavailable"))


try:
    from fastapi.testclient import TestClient  # noqa: E402
    from app.main import create_app  # noqa: E402
    HAS_FASTAPI = True
except Exception:  # noqa: BLE001
    HAS_FASTAPI = False


@unittest.skipUnless(HAS_FASTAPI, "FastAPI/httpx belum terpasang")
class TestMountedInServingApp(unittest.TestCase):
    def test_v1_is_mounted_before_static_frontend(self):
        with tempfile.TemporaryDirectory(dir=str(SERVING_DIR)) as tmp:
            tmp_path = Path(tmp)
            settings = Settings(
                delta_root=tmp_path / "no_delta", bukti_dir=REPO_ROOT / "bukti", data_dir=REPO_ROOT / "data",
                snapshot_path=tmp_path / "no_snapshot.json", static_dir=SERVING_DIR / "static",
                log_db_path=tmp_path / "m.db", root_path="/pabd-kel2", cors_origins=["*"], cache_ttl_seconds=0,
            )
            client = TestClient(create_app(settings))
            for path in ("/api/v1/overview", "/pabd-kel2/api/v1/overview"):
                r = client.get(path, params={"scope": "id", "from": "2026-01-01"})
                self.assertIn(r.status_code, (200, 503), path)
                self.assertTrue(r.headers["content-type"].startswith("application/json"), path)
            self.assertEqual(client.get("/api/v1/overview", params={"scope": "x"}).status_code, 400)
            self.assertEqual(client.get("/api/health").status_code, 200)
            self.assertEqual(client.get("/").status_code, 200)


if __name__ == "__main__":
    unittest.main()
