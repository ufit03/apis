import json
import os
import sqlite3
import threading
from datetime import datetime, timezone
from typing import Any, Dict, List, Optional


def utc_now_iso() -> str:
    return datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")


class UFitStore:
    """소켓 조절 이력, 과압 이상 알림, 캘리브레이션, 임계치 설정을 SQLite에 영속 저장하는 저장소."""

    def __init__(self, db_path: str = "data/ufit.db") -> None:
        self.db_path = db_path
        db_dir = os.path.dirname(db_path)
        if db_dir:
            os.makedirs(db_dir, exist_ok=True)
        self._lock = threading.RLock()
        self._conn = sqlite3.connect(db_path, check_same_thread=False)
        self._conn.row_factory = sqlite3.Row
        self._init_tables()

    def _init_tables(self) -> None:
        with self._lock:
            cur = self._conn.cursor()
            cur.executescript(
                """
                CREATE TABLE IF NOT EXISTS socket_logs (
                    log_id INTEGER PRIMARY KEY AUTOINCREMENT,
                    trigger TEXT NOT NULL,
                    action TEXT NOT NULL,
                    before_pressure INTEGER NOT NULL,
                    after_pressure INTEGER NOT NULL,
                    created_at TEXT NOT NULL
                );
                CREATE TABLE IF NOT EXISTS anomalies (
                    alert_id INTEGER PRIMARY KEY AUTOINCREMENT,
                    category TEXT NOT NULL,
                    severity TEXT NOT NULL,
                    channel INTEGER NOT NULL,
                    message TEXT NOT NULL,
                    resolved INTEGER NOT NULL DEFAULT 0,
                    created_at TEXT NOT NULL
                );
                CREATE TABLE IF NOT EXISTS calibrations (
                    calibration_id INTEGER PRIMARY KEY AUTOINCREMENT,
                    baseline_fsr TEXT NOT NULL,
                    note TEXT,
                    applied_at TEXT NOT NULL
                );
                CREATE TABLE IF NOT EXISTS thresholds (
                    id INTEGER PRIMARY KEY CHECK (id = 1),
                    max_safe_pressure INTEGER NOT NULL,
                    over_pressure_threshold INTEGER NOT NULL,
                    tolerance INTEGER NOT NULL,
                    sensitivity TEXT NOT NULL
                );
                """
            )
            cur.execute("SELECT COUNT(*) FROM thresholds WHERE id = 1")
            if cur.fetchone()[0] == 0:
                cur.execute(
                    """
                    INSERT INTO thresholds (id, max_safe_pressure, over_pressure_threshold, tolerance, sensitivity)
                    VALUES (1, 3800, 3500, 80, 'MEDIUM')
                    """
                )
            self._conn.commit()

    def add_socket_log(
        self,
        trigger: str,
        action: str,
        before_pressure: int,
        after_pressure: int,
    ) -> Dict[str, Any]:
        created_at = utc_now_iso()
        with self._lock:
            cur = self._conn.cursor()
            cur.execute(
                """
                INSERT INTO socket_logs (trigger, action, before_pressure, after_pressure, created_at)
                VALUES (?, ?, ?, ?, ?)
                """,
                (trigger, action, before_pressure, after_pressure, created_at),
            )
            self._conn.commit()
            return {
                "log_id": cur.lastrowid,
                "trigger": trigger,
                "action": action,
                "before_pressure": before_pressure,
                "after_pressure": after_pressure,
                "created_at": created_at,
            }

    def get_socket_logs(
        self,
        from_iso: Optional[str] = None,
        to_iso: Optional[str] = None,
        limit: int = 50,
    ) -> List[Dict[str, Any]]:
        query = "SELECT log_id, trigger, action, before_pressure, after_pressure, created_at FROM socket_logs WHERE 1=1"
        params: List[Any] = []
        if from_iso:
            query += " AND created_at >= ?"
            params.append(from_iso)
        if to_iso:
            query += " AND created_at <= ?"
            params.append(to_iso)
        query += " ORDER BY log_id DESC LIMIT ?"
        params.append(limit)
        with self._lock:
            rows = self._conn.execute(query, params).fetchall()
            return [dict(r) for r in rows]

    def add_anomaly(
        self,
        category: str,
        severity: str,
        channel: int,
        message: str,
    ) -> Dict[str, Any]:
        created_at = utc_now_iso()
        with self._lock:
            cur = self._conn.cursor()
            cur.execute(
                """
                INSERT INTO anomalies (category, severity, channel, message, resolved, created_at)
                VALUES (?, ?, ?, ?, 0, ?)
                """,
                (category, severity, channel, message, created_at),
            )
            self._conn.commit()
            return {
                "alert_id": cur.lastrowid,
                "category": category,
                "severity": severity,
                "channel": channel,
                "message": message,
                "resolved": False,
                "created_at": created_at,
            }

    def get_anomalies(
        self,
        status: Optional[str] = None,
        limit: int = 20,
    ) -> List[Dict[str, Any]]:
        query = "SELECT alert_id, category, severity, channel, resolved, created_at FROM anomalies WHERE 1=1"
        params: List[Any] = []
        if status == "UNRESOLVED":
            query += " AND resolved = 0"
        elif status == "RESOLVED":
            query += " AND resolved = 1"
        query += " ORDER BY alert_id DESC LIMIT ?"
        params.append(limit)
        with self._lock:
            rows = self._conn.execute(query, params).fetchall()
            return [
                {
                    "alert_id": r["alert_id"],
                    "category": r["category"],
                    "severity": r["severity"],
                    "channel": r["channel"],
                    "resolved": bool(r["resolved"]),
                    "created_at": r["created_at"],
                }
                for r in rows
            ]

    def ack_anomaly(self, alert_id: int) -> Optional[Dict[str, Any]]:
        with self._lock:
            cur = self._conn.cursor()
            row = cur.execute("SELECT alert_id FROM anomalies WHERE alert_id = ?", (alert_id,)).fetchone()
            if not row:
                return None
            cur.execute("UPDATE anomalies SET resolved = 1 WHERE alert_id = ?", (alert_id,))
            self._conn.commit()
            return {"alert_id": alert_id, "resolved": True}

    def add_calibration(self, baseline_fsr: List[int], note: Optional[str] = None) -> Dict[str, Any]:
        applied_at = utc_now_iso()
        with self._lock:
            cur = self._conn.cursor()
            cur.execute(
                """
                INSERT INTO calibrations (baseline_fsr, note, applied_at)
                VALUES (?, ?, ?)
                """,
                (json.dumps(baseline_fsr), note, applied_at),
            )
            self._conn.commit()
            return {
                "calibration_id": cur.lastrowid,
                "baseline_fsr": baseline_fsr,
                "applied_at": applied_at,
            }

    def get_latest_calibration(self) -> Optional[Dict[str, Any]]:
        with self._lock:
            row = self._conn.execute(
                "SELECT calibration_id, baseline_fsr, note, applied_at FROM calibrations ORDER BY calibration_id DESC LIMIT 1"
            ).fetchone()
            if not row:
                return None
            return {
                "calibration_id": row["calibration_id"],
                "baseline_fsr": json.loads(row["baseline_fsr"]),
                "note": row["note"],
                "applied_at": row["applied_at"],
            }

    def get_thresholds(self) -> Dict[str, Any]:
        with self._lock:
            row = self._conn.execute(
                "SELECT max_safe_pressure, over_pressure_threshold, tolerance, sensitivity FROM thresholds WHERE id = 1"
            ).fetchone()
            return dict(row)

    def update_thresholds(
        self,
        max_safe_pressure: int,
        over_pressure_threshold: int,
        tolerance: int,
        sensitivity: str,
    ) -> Dict[str, Any]:
        with self._lock:
            self._conn.execute(
                """
                UPDATE thresholds
                SET max_safe_pressure = ?, over_pressure_threshold = ?, tolerance = ?, sensitivity = ?
                WHERE id = 1
                """,
                (max_safe_pressure, over_pressure_threshold, tolerance, sensitivity),
            )
            self._conn.commit()
            return self.get_thresholds()

    def close(self) -> None:
        with self._lock:
            self._conn.close()
