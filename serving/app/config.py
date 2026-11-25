"""Konfigurasi environment untuk FastAPI Serving Layer (siap sub-path Lab SKJ)."""
from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path

BASE_DIR = Path(__file__).resolve().parent.parent
REPO_ROOT = BASE_DIR.parent


def _normalize_root_path(value: str) -> str:
    cleaned = (value or "").strip()
    if not cleaned or cleaned == "/":
        return ""
    if not cleaned.startswith("/"):
        cleaned = "/" + cleaned
    return cleaned.rstrip("/")


@dataclass(frozen=True)
class Settings:
    delta_root: Path
    bukti_dir: Path
    data_dir: Path
    snapshot_path: Path
    static_dir: Path
    log_db_path: Path
    root_path: str
    cors_origins: list[str]
    cache_ttl_seconds: int
    app_title: str = "Lakehouse Mitigasi Gempa NTT — Kelompok 2"
    app_version: str = "1.1.0"

    @classmethod
    def from_env(cls) -> "Settings":
        delta_env = os.getenv("DELTA_ROOT", "").strip()
        if delta_env:
            delta_root = Path(delta_env)
        else:
            delta_root = Path("/delta") if Path("/delta").exists() else (REPO_ROOT / "delta")

        bukti_env = os.getenv("BUKTI_DIR", "").strip()
        bukti_dir = Path(bukti_env) if bukti_env else (REPO_ROOT / "bukti")

        data_env = os.getenv("DATA_DIR", "").strip()
        if data_env:
            data_dir = Path(data_env)
        else:
            data_dir = Path("/app/data") if Path("/app/data").exists() else (REPO_ROOT / "data")

        snapshot_env = os.getenv("SNAPSHOT_PATH", "").strip()
        snapshot_path = (
            Path(snapshot_env)
            if snapshot_env
            else (BASE_DIR / "static" / "data" / "snapshot.json")
        )

        log_db_env = os.getenv("LOG_DB_PATH", "").strip()
        if log_db_env:
            log_db_path = Path(log_db_env)
        else:
            log_db_path = (
                Path("/app/logs/monitoring.db")
                if Path("/app/logs").exists()
                else (BASE_DIR / "logs" / "monitoring.db")
            )

        static_dir = BASE_DIR / "static"
        root_path = _normalize_root_path(os.getenv("ROOT_PATH", ""))

        cors_raw = os.getenv("CORS_ORIGINS", "*").strip()
        cors_origins = [o.strip() for o in cors_raw.split(",") if o.strip()] or ["*"]

        try:
            cache_ttl = max(0, int(os.getenv("CACHE_TTL_SECONDS", "15")))
        except ValueError:
            cache_ttl = 15

        return cls(
            delta_root=delta_root,
            bukti_dir=bukti_dir,
            data_dir=data_dir,
            snapshot_path=snapshot_path,
            static_dir=static_dir,
            log_db_path=log_db_path,
            root_path=root_path,
            cors_origins=cors_origins,
            cache_ttl_seconds=cache_ttl,
        )
