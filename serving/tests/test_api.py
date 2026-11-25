"""Pengujian otomatis Serving Layer FastAPI: mode bukti fallback, snapshot JSON, dan live Delta Lake."""
from __future__ import annotations

import json
import py_compile
import sys
import tempfile
import unittest
from pathlib import Path

SERVING_DIR = Path(__file__).resolve().parent.parent
REPO_ROOT = SERVING_DIR.parent
sys.path.insert(0, str(SERVING_DIR))

from fastapi.testclient import TestClient  # noqa: E402

from app.config import Settings  # noqa: E402
from app.delta_reader import HAS_DELTALAKE  # noqa: E402
from app.main import create_app  # noqa: E402


class TestServingAPI(unittest.TestCase):
    def _make_settings(
        self,
        delta_root: Path,
        snapshot_path: Path,
        root_path: str = "",
        log_db_path: Path | None = None,
    ) -> Settings:
        return Settings(
            delta_root=delta_root,
            bukti_dir=REPO_ROOT / "bukti",
            data_dir=REPO_ROOT / "data",
            snapshot_path=snapshot_path,
            static_dir=SERVING_DIR / "static",
            log_db_path=log_db_path or (delta_root.parent / "test_monitoring.db"),
            root_path=root_path,
            cors_origins=["*"],
            cache_ttl_seconds=0,
        )

    def test_bukti_fallback_and_static_assets(self):
        with tempfile.TemporaryDirectory(dir=str(SERVING_DIR)) as tmp:
            tmp_path = Path(tmp)
            cfg = self._make_settings(
                delta_root=tmp_path / "no_delta",
                snapshot_path=tmp_path / "no_snapshot.json",
                root_path="/pabd-kel2",
            )
            app = create_app(cfg)
            self.assertEqual(app.state.settings.root_path, "/pabd-kel2")

            client = TestClient(app)

            # Health check
            r = client.get("/api/health")
            self.assertEqual(r.status_code, 200)
            body = r.json()
            self.assertEqual(body["status"], "ok")
            self.assertEqual(body["data_source"], "bukti")
            self.assertEqual(body["root_path"], "/pabd-kel2")

            # Overview Medallion
            r = client.get("/api/overview")
            self.assertEqual(r.status_code, 200)
            ov = r.json()
            self.assertTrue(ov["medallion"]["verifikasi_m3_lulus"])
            self.assertEqual(ov["medallion"]["row_counts"]["gold.prioritas_area"], 22)
            self.assertEqual(ov["medallion"]["row_counts"]["silver.quarantine"], 29)
            self.assertGreaterEqual(len(ov["experiments"]), 6)

            # Gold prioritas area + filter
            r = client.get("/api/gold/prioritas-area")
            self.assertEqual(r.status_code, 200)
            self.assertGreaterEqual(r.json()["total"], 5)
            self.assertEqual(r.json()["rows"][0]["nama_wilayah"], "Manggarai")

            r_filt = client.get("/api/gold/prioritas-area", params={"wilayah": "Kupang"})
            self.assertEqual(r_filt.status_code, 200)
            self.assertEqual(r_filt.json()["total"], 1)
            self.assertEqual(r_filt.json()["rows"][0]["nama_wilayah"], "Kota Kupang")

            # Quarantine
            r_q = client.get("/api/silver/quarantine")
            self.assertEqual(r_q.status_code, 200)
            self.assertEqual(r_q.json()["total_quarantine"], 29)

            # Delta log & Time Travel
            r_h = client.get("/api/delta/history")
            self.assertEqual(r_h.status_code, 200)
            hist = r_h.json()
            self.assertEqual(hist["selected_table"], "silver.laporan_edge_aktif")
            self.assertGreaterEqual(len(hist["history"]["commits"]), 2)
            self.assertTrue(hist["time_travel"]["available"])
            self.assertEqual(hist["time_travel"]["report_id"], "RPT-0008")

            # Static dashboard assets + Leaflet vendor
            self.assertEqual(client.get("/").status_code, 200)
            self.assertIn("Dashboard Lakehouse Mitigasi Gempa NTT", client.get("/").text)
            self.assertEqual(client.get("/css/styles.css").status_code, 200)
            self.assertEqual(client.get("/js/app.js").status_code, 200)
            self.assertEqual(client.get("/vendor/leaflet/leaflet.js").status_code, 200)
            self.assertEqual(client.get("/vendor/leaflet/leaflet.css").status_code, 200)

            # Map earthquakes API (Indonesia clusters + NTT epicenters + 22 kab/kota)
            r_map = client.get("/api/map/earthquakes")
            self.assertEqual(r_map.status_code, 200)
            geo = r_map.json()["geospatial"]
            self.assertEqual(len(geo["ntt_regions"]), 22)
            self.assertGreater(len(geo["ntt_events"]), 0)
            self.assertTrue(any(c["is_focus"] for c in geo["indonesia_clusters"]))

            r_map_m5 = client.get("/api/map/earthquakes", params={"min_mag": 5.0})
            self.assertEqual(r_map_m5.status_code, 200)
            for ev in r_map_m5.json()["geospatial"]["ntt_events"]:
                self.assertGreaterEqual(ev["magnitudo"], 5.0)

            # History log monitoring (pembaruan data + kunjungan website persisten)
            r_post = client.post(
                "/api/history/visit",
                json={"section": "sec-map", "path": "/pabd-kel2/#sec-map"},
                headers={"X-Forwarded-For": "10.20.30.44", "User-Agent": "Mozilla/5.0 Chrome/120 Windows"},
            )
            self.assertEqual(r_post.status_code, 200)
            self.assertEqual(r_post.json()["entry"]["client_ip_masked"], "10.20.30.x")
            self.assertIn("Chrome", r_post.json()["entry"]["user_agent_short"])

            r_logs_all = client.get("/api/history/logs", params={"log_type": "all"}).json()
            self.assertGreater(r_logs_all["summary"]["total_visits"], 0)
            self.assertGreater(r_logs_all["summary"]["total_data_updates"], 0)
            self.assertGreater(len(r_logs_all["combined_logs"]), 0)

            r_logs_data = client.get("/api/history/logs", params={"log_type": "data"}).json()
            self.assertTrue(all(x["category"] == "data" for x in r_logs_data["combined_logs"]))

            r_logs_visit = client.get("/api/history/logs", params={"log_type": "visit"}).json()
            self.assertTrue(all(x["category"] == "visit" for x in r_logs_visit["combined_logs"]))

            # Simulasi container restart: buat app baru memakai file SQLite yang sama
            app_restarted = create_app(cfg)
            client2 = TestClient(app_restarted)
            r_after_restart = client2.get("/api/history/logs", params={"log_type": "visit"}).json()
            self.assertGreaterEqual(
                r_after_restart["summary"]["total_visits"],
                r_logs_all["summary"]["total_visits"],
            )

    def test_snapshot_json_mode(self):
        with tempfile.TemporaryDirectory(dir=str(SERVING_DIR)) as tmp:
            tmp_path = Path(tmp)
            # Ambil payload dari bukti mode lalu tulis sebagai snapshot.json
            base_cfg = self._make_settings(tmp_path / "no_delta", tmp_path / "none.json")
            base_client = TestClient(create_app(base_cfg))
            snap = base_client.get("/api/snapshot").json()
            snap["meta"]["partial"] = False
            snap_file = tmp_path / "snapshot.json"
            snap_file.write_text(json.dumps(snap), encoding="utf-8")

            cfg = self._make_settings(tmp_path / "no_delta", snap_file)
            client = TestClient(create_app(cfg))
            health = client.get("/api/health").json()
            self.assertEqual(health["data_source"], "snapshot")
            self.assertFalse(health["partial"])

    @staticmethod
    def _arrow_type_to_delta(pa_type) -> str:
        t = str(pa_type)
        if t.startswith("int64"):
            return "long"
        if t.startswith("int32"):
            return "integer"
        if t.startswith("double") or t.startswith("float"):
            return "double"
        return "string"

    @classmethod
    def _write_delta_fixture(
        cls,
        table_dir: Path,
        table_pa,
        *,
        version: int = 0,
        operation: str = "WRITE",
        remove_file: str | None = None,
        metrics: dict | None = None,
    ) -> str:
        import pyarrow.parquet as pq

        log_dir = table_dir / "_delta_log"
        log_dir.mkdir(parents=True, exist_ok=True)
        fname = f"part-0000{version}-fixture.snappy.parquet"
        pq.write_table(table_pa, table_dir / fname)
        size_bytes = (table_dir / fname).stat().st_size

        actions = [
            {
                "commitInfo": {
                    "timestamp": 1794399021474 + version * 15000,
                    "operation": operation,
                    "isolationLevel": "Serializable",
                    "isBlindAppend": False,
                    "engineInfo": "Apache-Spark/4.2.0 Delta-Lake/4.4.0",
                    "operationParameters": {"mode": "Overwrite"} if version == 0 else {"predicate": "s.report_id = t.report_id"},
                    "operationMetrics": metrics or {"numOutputRows": str(table_pa.num_rows), "numFiles": "1"},
                }
            }
        ]
        if version == 0:
            schema = {
                "type": "struct",
                "fields": [
                    {
                        "name": field.name,
                        "type": cls._arrow_type_to_delta(field.type),
                        "nullable": True,
                        "metadata": {},
                    }
                    for field in table_pa.schema
                ],
            }
            actions.append({"protocol": {"minReaderVersion": 1, "minWriterVersion": 2}})
            actions.append(
                {
                    "metaData": {
                        "id": f"tbl-{table_dir.name}",
                        "format": {"provider": "parquet", "options": {}},
                        "schemaString": json.dumps(schema),
                        "partitionColumns": [],
                        "configuration": {},
                        "createdTime": 1794399017598,
                    }
                }
            )
        if remove_file:
            actions.append(
                {
                    "remove": {
                        "path": remove_file,
                        "deletionTimestamp": 1794399036000,
                        "dataChange": True,
                    }
                }
            )
        actions.append(
            {
                "add": {
                    "path": fname,
                    "partitionValues": {},
                    "size": size_bytes,
                    "modificationTime": 1794399021047 + version * 15000,
                    "dataChange": True,
                    "stats": json.dumps({"numRecords": table_pa.num_rows}),
                }
            }
        )
        (log_dir / f"{version:020d}.json").write_text(
            "\n".join(json.dumps(a) for a in actions) + "\n",
            encoding="utf-8",
        )
        return fname

    @unittest.skipUnless(HAS_DELTALAKE, "Library deltalake tidak terpasang")
    def test_live_delta_lake_readonly_and_timetravel(self):
        import pyarrow as pa

        with tempfile.TemporaryDirectory(dir=str(SERVING_DIR)) as tmp:
            delta_root = Path(tmp) / "delta"

            # Buat tabel gold/prioritas_area
            self._write_delta_fixture(
                delta_root / "gold" / "prioritas_area",
                pa.table(
                    {
                        "wilayah_id": ["NTT-16", "NTT-01"],
                        "nama_wilayah": ["Manggarai", "Kota Kupang"],
                        "populasi": [144235, 155469],
                        "indeks_risiko": [0.51, 0.792],
                        "jumlah_gempa": [1, 2],
                        "mag_maks": [5.2, 4.8],
                        "jumlah_laporan": [7, 6],
                        "jiwa_terdampak": [18122, 13171],
                        "jalan_putus": [3, 1],
                        "jalan_terbatas": [1, 2],
                        "skor_prioritas": [162.58, 152.29],
                    }
                ),
            )

            # Buat tabel gold/status_akses_fasilitas
            self._write_delta_fixture(
                delta_root / "gold" / "status_akses_fasilitas",
                pa.table(
                    {
                        "wilayah_id": ["NTT-16", "NTT-01"],
                        "jenis_fasilitas": ["puskesmas", "jembatan"],
                        "jumlah_fasilitas": [3, 2],
                        "akses_putus": [2, 0],
                        "akses_terbatas": [1, 1],
                        "akses_lancar": [0, 1],
                    }
                ),
            )

            # Buat tabel gold/rekap_bantuan
            self._write_delta_fixture(
                delta_root / "gold" / "rekap_bantuan",
                pa.table(
                    {
                        "wilayah_id": ["NTT-16", "NTT-01"],
                        "kebutuhan_utama": ["tenda", "air bersih"],
                        "jumlah_laporan": [4, 3],
                        "jiwa_terdampak": [11000, 8200],
                    }
                ),
            )

            # Buat tabel silver/quarantine
            self._write_delta_fixture(
                delta_root / "silver" / "quarantine",
                pa.table(
                    {
                        "jenis_record": ["laporan_edge", "gempa"],
                        "record_id": ["RPT-BAD-01", "USGS-BAD-01"],
                        "sumber": ["Edge Node BPBD (sintetis)", "USGS"],
                        "alasan": ["koordinat_di_luar_NTT", "koordinat_di_luar_cakupan"],
                        "payload_ringkas": ['{"lat":1.0}', '{"lat":40.0}'],
                    }
                ),
            )

            # Buat tabel silver/laporan_edge_aktif dengan 2 versi (v0 WRITE -> v1 MERGE)
            edge_dir = delta_root / "silver" / "laporan_edge_aktif"
            f0 = self._write_delta_fixture(
                edge_dir,
                pa.table(
                    {
                        "report_id": ["RPT-0008", "RPT-0009"],
                        "wilayah_id": ["NTT-09", "NTT-10"],
                        "revision": [1, 1],
                        "status_jalan": ["lancar", "putus"],
                        "jiwa_terdampak": [1279, 3382],
                        "event_time": ["2026-11-11T02:58:00Z", "2026-11-11T06:11:00Z"],
                        "received_at": ["2026-11-11T03:40:00Z", "2026-11-11T06:16:00Z"],
                    }
                ),
                version=0,
                operation="WRITE",
            )
            self._write_delta_fixture(
                edge_dir,
                pa.table(
                    {
                        "report_id": ["RPT-0008", "RPT-0009"],
                        "wilayah_id": ["NTT-09", "NTT-10"],
                        "revision": [2, 1],
                        "status_jalan": ["putus", "putus"],
                        "jiwa_terdampak": [2046, 3382],
                        "event_time": ["2026-11-11T02:58:00Z", "2026-11-11T06:11:00Z"],
                        "received_at": ["2026-11-11T11:46:00Z", "2026-11-11T06:16:00Z"],
                    }
                ),
                version=1,
                operation="MERGE",
                remove_file=f0,
                metrics={"numSourceRows": "1", "numTargetRowsUpdated": "1", "numOutputRows": "2"},
            )

            cfg = self._make_settings(delta_root, Path(tmp) / "no_snap.json")
            client = TestClient(create_app(cfg))

            # Pastikan mode aktif adalah live Delta Lake
            health = client.get("/api/health").json()
            self.assertEqual(health["data_source"], "delta")
            self.assertFalse(health["partial"])
            self.assertIn("gold.prioritas_area", health["available_delta_tables"])

            # Filter akses fasilitas & join nama_wilayah
            r_akses = client.get("/api/gold/akses-fasilitas", params={"status_akses": "putus"}).json()
            self.assertEqual(r_akses["total"], 1)
            self.assertEqual(r_akses["rows"][0]["nama_wilayah"], "Manggarai")

            # Filter rekap bantuan
            r_ban = client.get("/api/gold/rekap-bantuan", params={"kebutuhan_utama": "tenda"}).json()
            self.assertEqual(r_ban["total"], 1)
            self.assertEqual(r_ban["rows"][0]["jiwa_terdampak"], 11000)

            # Filter quarantine
            r_q = client.get("/api/silver/quarantine", params={"jenis_record": "laporan_edge"}).json()
            self.assertEqual(r_q["rows_total"], 1)
            self.assertEqual(r_q["rows"][0]["record_id"], "RPT-BAD-01")

            # Delta log & live Time Travel v0 vs v1
            r_hist = client.get("/api/delta/history", params={"table": "silver.laporan_edge_aktif"}).json()
            self.assertEqual(r_hist["history"]["version_count"], 2)
            ops = [c["operation"] for c in r_hist["history"]["commits"]]
            self.assertIn("MERGE", ops)
            tt = r_hist["time_travel"]
            self.assertTrue(tt["available"])
            self.assertEqual(tt["source"], "delta_live")
            self.assertEqual(tt["before"]["revision"], 1)
            self.assertEqual(tt["before"]["status_jalan"], "lancar")
            self.assertEqual(tt["after"]["revision"], 2)
            self.assertEqual(tt["after"]["status_jalan"], "putus")
            self.assertEqual(tt["after"]["jiwa_terdampak"], 2046)

    def test_pipeline_medallion_syntax_intact(self):
        # Pastikan pipeline_medallion.py & eksperimen_storage.py valid sintaksnya
        py_compile.compile(str(REPO_ROOT / "lokal" / "pipeline_medallion.py"), doraise=True)
        py_compile.compile(str(REPO_ROOT / "lokal" / "eksperimen_storage.py"), doraise=True)


if __name__ == "__main__":
    unittest.main()
