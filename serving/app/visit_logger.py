"""Pencatat kunjungan website persisten berbasis SQLite ringan (WAL mode, privasi-aman)."""
from __future__ import annotations

import datetime as dt
import ipaddress
import sqlite3
import threading
from pathlib import Path
from typing import Any


def mask_ip(raw_ip: str | None) -> str:
    """Samarkan oktet terakhir IPv4 atau segmen akhir IPv6 agar aman ditampilkan di log."""
    ip_str = (raw_ip or "").split(",")[0].strip()
    if not ip_str:
        return "unknown"
    try:
        addr = ipaddress.ip_address(ip_str)
        if isinstance(addr, ipaddress.IPv4Address):
            parts = ip_str.split(".")
            return f"{parts[0]}.{parts[1]}.{parts[2]}.x"
        hextets = addr.exploded.split(":")
        return ":".join(hextets[:3]) + "::xxxx"
    except ValueError:
        return ip_str[:16]


def summarize_user_agent(ua: str | None) -> str:
    """Ringkas string User-Agent menjadi label browser/client + OS yang rapi dan aman."""
    text = (ua or "").strip()
    if not text:
        return "Unknown Client"
    low = text.lower()

    if "curl" in low:
        client = "curl"
    elif "python-httpx" in low or "testclient" in low:
        client = "HTTPX/TestClient"
    elif "python-urllib" in low or "python-requests" in low:
        client = "Python HTTP"
    elif "edg/" in low or "edge/" in low:
        client = "Edge"
    elif "firefox/" in low:
        client = "Firefox"
    elif "opr/" in low or "opera" in low:
        client = "Opera"
    elif "chrome/" in low or "crios/" in low:
        client = "Chrome"
    elif "safari/" in low:
        client = "Safari"
    else:
        client = text[:28]

    if "windows" in low:
        os_name = "Windows"
    elif "android" in low:
        os_name = "Android"
    elif "iphone" in low or "ipad" in low or "ios" in low:
        os_name = "iOS"
    elif "mac os" in low or "macintosh" in low:
        os_name = "macOS"
    elif "linux" in low:
        os_name = "Linux"
    else:
        os_name = ""

    return f"{client} · {os_name}" if os_name else client


class VisitLogStore:
    """Penyimpanan SQLite ringan untuk audit kunjungan halaman & endpoint dashboard."""

    def __init__(self, db_path: Path, max_rows: int = 5000) -> None:
        self.db_path = db_path
        self.max_rows = max_rows
        self._lock = threading.Lock()
        self._init_db()

    def _connect(self) -> sqlite3.Connection:
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        conn = sqlite3.connect(str(self.db_path), timeout=5.0, check_same_thread=False)
        conn.row_factory = sqlite3.Row
        return conn

    def _init_db(self) -> None:
        with self._lock:
            conn = self._connect()
            try:
                conn.execute("PRAGMA journal_mode=WAL;")
                conn.execute("PRAGMA synchronous=NORMAL;")
                conn.execute(
                    """
                    CREATE TABLE IF NOT EXISTS visit_logs (
                        id INTEGER PRIMARY KEY AUTOINCREMENT,
                        timestamp TEXT NOT NULL,
                        method TEXT NOT NULL,
                        path TEXT NOT NULL,
                        section TEXT NOT NULL,
                        status_code INTEGER NOT NULL,
                        duration_ms REAL NOT NULL,
                        client_ip_masked TEXT NOT NULL,
                        user_agent_short TEXT NOT NULL,
                        event_kind TEXT NOT NULL DEFAULT 'request'
                    )
                    """
                )
                conn.execute(
                    "CREATE INDEX IF NOT EXISTS idx_visit_logs_ts ON visit_logs (timestamp DESC)"
                )
                conn.execute(
                    "CREATE INDEX IF NOT EXISTS idx_visit_logs_section ON visit_logs (section)"
                )
                conn.commit()
            finally:
                conn.close()

    def record_visit(
        self,
        *,
        method: str,
        path: str,
        section: str,
        status_code: int,
        duration_ms: float,
        client_ip: str | None,
        user_agent: str | None,
        event_kind: str = "request",
    ) -> dict[str, Any]:
        ts = dt.datetime.now(dt.timezone.utc).isoformat()
        masked = mask_ip(client_ip)
        ua_short = summarize_user_agent(user_agent)
        clean_path = (path or "/")[:180]
        clean_section = (section or "dashboard")[:64]

        with self._lock:
            conn = self._connect()
            try:
                cur = conn.execute(
                    """
                    INSERT INTO visit_logs (
                        timestamp, method, path, section, status_code,
                        duration_ms, client_ip_masked, user_agent_short, event_kind
                    )
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        ts,
                        method.upper()[:12],
                        clean_path,
                        clean_section,
                        int(status_code),
                        round(float(duration_ms), 2),
                        masked,
                        ua_short,
                        event_kind[:24],
                    ),
                )
                row_id = cur.lastrowid

                # Pangkas log sangat lama agar file SQLite tetap ringan
                if row_id and row_id % 250 == 0:
                    conn.execute(
                        """
                        DELETE FROM visit_logs
                        WHERE id NOT IN (
                            SELECT id FROM visit_logs ORDER BY id DESC LIMIT ?
                        )
                        """,
                        (self.max_rows,),
                    )
                conn.commit()
            finally:
                conn.close()

        return {
            "id": row_id,
            "timestamp": ts,
            "method": method.upper(),
            "path": clean_path,
            "section": clean_section,
            "status_code": int(status_code),
            "duration_ms": round(float(duration_ms), 2),
            "client_ip_masked": masked,
            "user_agent_short": ua_short,
            "event_kind": event_kind,
        }

    def query_visits(
        self,
        *,
        limit: int = 80,
        search: str | None = None,
        section: str | None = None,
    ) -> list[dict[str, Any]]:
        sql = "SELECT * FROM visit_logs WHERE 1=1"
        params: list[Any] = []
        if section and section.lower() != "semua":
            sql += " AND section = ?"
            params.append(section)
        if search:
            like = f"%{search.strip()}%"
            sql += " AND (path LIKE ? OR section LIKE ? OR user_agent_short LIKE ? OR client_ip_masked LIKE ?)"
            params.extend([like, like, like, like])
        sql += " ORDER BY id DESC LIMIT ?"
        params.append(max(1, min(limit, 500)))

        with self._lock:
            conn = self._connect()
            try:
                rows = conn.execute(sql, params).fetchall()
                return [dict(r) for r in rows]
            finally:
                conn.close()

    def get_summary(self) -> dict[str, Any]:
        cutoff_24h = (dt.datetime.now(dt.timezone.utc) - dt.timedelta(hours=24)).isoformat()
        with self._lock:
            conn = self._connect()
            try:
                total = conn.execute("SELECT COUNT(*) FROM visit_logs").fetchone()[0]
                last_24h = conn.execute(
                    "SELECT COUNT(*) FROM visit_logs WHERE timestamp >= ?", (cutoff_24h,)
                ).fetchone()[0]
                unique_clients = conn.execute(
                    "SELECT COUNT(DISTINCT client_ip_masked || '|' || user_agent_short) FROM visit_logs"
                ).fetchone()[0]
                last_row = conn.execute(
                    "SELECT timestamp, path, section FROM visit_logs ORDER BY id DESC LIMIT 1"
                ).fetchone()
                top_sections = conn.execute(
                    """
                    SELECT section, COUNT(*) AS hits
                    FROM visit_logs
                    GROUP BY section
                    ORDER BY hits DESC
                    LIMIT 6
                    """
                ).fetchall()
            finally:
                conn.close()

        return {
            "total_visits": int(total),
            "visits_24h": int(last_24h),
            "unique_clients": int(unique_clients),
            "last_visit_at": last_row["timestamp"] if last_row else None,
            "last_visit_path": last_row["path"] if last_row else None,
            "top_sections": [{"section": r["section"], "hits": int(r["hits"])} for r in top_sections],
            "db_path": str(self.db_path),
        }
