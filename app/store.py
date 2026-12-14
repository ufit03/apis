import json
import logging
import os
import threading
import time
from datetime import datetime, timezone
from typing import Any, Dict, List, Optional

import pymysql
from pymysql.cursors import DictCursor

logger = logging.getLogger(__name__)


def utc_now_iso() -> str:
    return datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")


class UFitStore:
    """소켓 조절 이력, 과압 이상 알림, 캘리브레이션, 임계치 설정을 MySQL(pymysql)에 영속 저장하는 저장소.
    MySQL 연결 불가 시 서버 크래시 없이 인메모리 폴백으로 동작합니다.
    """

    def __init__(
        self,
        host: Optional[str] = None,
        port: Optional[int] = None,
        user: Optional[str] = None,
        password: Optional[str] = None,
        database: Optional[str] = None,
    ) -> None:
        self.host = host or os.getenv("MYSQL_HOST", "127.0.0.1")
        self.port = port or int(os.getenv("MYSQL_PORT", "3306"))
        self.user = user or os.getenv("MYSQL_USER", "root")
        self.password = password if password is not None else os.getenv("MYSQL_PASSWORD", "")
        self.database = database or os.getenv("MYSQL_DATABASE", "ufit")

        self._lock = threading.RLock()
        self._conn: Optional[pymysql.connections.Connection] = None
        self._memory_mode = False
        self._mem_logs: List[Dict[str, Any]] = []
        self._mem_anomalies: List[Dict[str, Any]] = []
        self._mem_calibrations: List[Dict[str, Any]] = []
        self._mem_thresholds: Dict[str, Any] = {
            "max_safe_pressure": 3800,
            "over_pressure_threshold": 3500,
            "tolerance": 80,
            "sensitivity": "MEDIUM",
        }

        retries = max(1, int(os.getenv("MYSQL_CONNECT_RETRIES", "1")))
        retry_delay = max(0.1, float(os.getenv("MYSQL_CONNECT_RETRY_DELAY", "1.0")))
        last_exc: Optional[Exception] = None
        for attempt in range(1, retries + 1):
            try:
                self._ensure_database()
                self._conn = self._connect(with_db=True)
                self._init_tables()
                logger.info("MySQL(pymysql) 저장소 초기화 완료 (%s:%s/%s)", self.host, self.port, self.database)
                last_exc = None
                break
            except Exception as exc:
                last_exc = exc
                if attempt < retries:
                    logger.info("MySQL 연결 대기 중 (%d/%d): %s", attempt, retries, exc)
                    time.sleep(retry_delay)

        if last_exc is not None:
            self._memory_mode = True
            self._conn = None
            logger.warning("MySQL 연결 실패(%s) -> 인메모리 폴백 모드로 동작합니다.", last_exc)

    def _connect(self, with_db: bool = True) -> pymysql.connections.Connection:
        kwargs: Dict[str, Any] = {
            "host": self.host,
            "port": self.port,
            "user": self.user,
            "password": self.password,
            "charset": "utf8mb4",
            "cursorclass": DictCursor,
            "autocommit": False,
        }
        if with_db:
            kwargs["database"] = self.database
        return pymysql.connect(**kwargs)

    def _ensure_database(self) -> None:
        conn = self._connect(with_db=False)
        try:
            with conn.cursor() as cur:
                cur.execute(
                    f"CREATE DATABASE IF NOT EXISTS `{self.database}` "
                    "CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci"
                )
            conn.commit()
        finally:
            conn.close()

    def _ensure_connected(self) -> None:
        if self._conn is None or not self._conn.open:
            self._conn = self._connect(with_db=True)
        else:
            self._conn.ping(reconnect=True)

    def _init_tables(self) -> None:
        with self._lock:
            self._ensure_connected()
            with self._conn.cursor() as cur:
                cur.execute(
                    """
                    CREATE TABLE IF NOT EXISTS socket_logs (
                        log_id INT AUTO_INCREMENT PRIMARY KEY,
                        `trigger` VARCHAR(64) NOT NULL,
                        action VARCHAR(64) NOT NULL,
                        before_pressure INT NOT NULL,
                        after_pressure INT NOT NULL,
                        created_at VARCHAR(64) NOT NULL
                    ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4
                    """
                )
                cur.execute(
                    """
                    CREATE TABLE IF NOT EXISTS anomalies (
                        alert_id INT AUTO_INCREMENT PRIMARY KEY,
                        category VARCHAR(64) NOT NULL,
                        severity VARCHAR(32) NOT NULL,
                        channel INT NOT NULL,
                        message TEXT NOT NULL,
                        resolved TINYINT(1) NOT NULL DEFAULT 0,
                        created_at VARCHAR(64) NOT NULL
                    ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4
                    """
                )
                cur.execute(
                    """
                    CREATE TABLE IF NOT EXISTS calibrations (
                        calibration_id INT AUTO_INCREMENT PRIMARY KEY,
                        baseline_fsr TEXT NOT NULL,
                        note TEXT NULL,
                        applied_at VARCHAR(64) NOT NULL
                    ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4
                    """
                )
                cur.execute(
                    """
                    CREATE TABLE IF NOT EXISTS thresholds (
                        id INT PRIMARY KEY,
                        max_safe_pressure INT NOT NULL,
                        over_pressure_threshold INT NOT NULL,
                        tolerance INT NOT NULL,
                        sensitivity VARCHAR(32) NOT NULL
                    ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4
                    """
                )
                cur.execute("SELECT COUNT(*) AS cnt FROM thresholds WHERE id = 1")
                row = cur.fetchone()
                if not row or row["cnt"] == 0:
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
            if self._memory_mode:
                item = {
                    "log_id": len(self._mem_logs) + 1,
                    "trigger": trigger,
                    "action": action,
                    "before_pressure": before_pressure,
                    "after_pressure": after_pressure,
                    "created_at": created_at,
                }
                self._mem_logs.append(item)
                return item
            self._ensure_connected()
            with self._conn.cursor() as cur:
                cur.execute(
                    """
                    INSERT INTO socket_logs (`trigger`, action, before_pressure, after_pressure, created_at)
                    VALUES (%s, %s, %s, %s, %s)
                    """,
                    (trigger, action, before_pressure, after_pressure, created_at),
                )
                log_id = cur.lastrowid
            self._conn.commit()
            return {
                "log_id": log_id,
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
        query = (
            "SELECT log_id, `trigger`, action, before_pressure, after_pressure, created_at "
            "FROM socket_logs WHERE 1=1"
        )
        params: List[Any] = []
        if from_iso:
            query += " AND created_at >= %s"
            params.append(from_iso)
        if to_iso:
            query += " AND created_at <= %s"
            params.append(to_iso)
        query += " ORDER BY log_id DESC LIMIT %s"
        params.append(int(limit))
        with self._lock:
            if self._memory_mode:
                rows = list(reversed(self._mem_logs))
                if from_iso:
                    rows = [r for r in rows if r["created_at"] >= from_iso]
                if to_iso:
                    rows = [r for r in rows if r["created_at"] <= to_iso]
                return rows[: int(limit)]
            self._ensure_connected()
            with self._conn.cursor() as cur:
                cur.execute(query, params)
                rows = cur.fetchall()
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
            if self._memory_mode:
                item = {
                    "alert_id": len(self._mem_anomalies) + 1,
                    "category": category,
                    "severity": severity,
                    "channel": channel,
                    "message": message,
                    "resolved": False,
                    "created_at": created_at,
                }
                self._mem_anomalies.append(item)
                return item
            self._ensure_connected()
            with self._conn.cursor() as cur:
                cur.execute(
                    """
                    INSERT INTO anomalies (category, severity, channel, message, resolved, created_at)
                    VALUES (%s, %s, %s, %s, 0, %s)
                    """,
                    (category, severity, channel, message, created_at),
                )
                alert_id = cur.lastrowid
            self._conn.commit()
            return {
                "alert_id": alert_id,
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
        query += " ORDER BY alert_id DESC LIMIT %s"
        params.append(int(limit))
        with self._lock:
            if self._memory_mode:
                rows = list(reversed(self._mem_anomalies))
                if status == "UNRESOLVED":
                    rows = [r for r in rows if not r["resolved"]]
                elif status == "RESOLVED":
                    rows = [r for r in rows if r["resolved"]]
                return rows[: int(limit)]
            self._ensure_connected()
            with self._conn.cursor() as cur:
                cur.execute(query, params)
                rows = cur.fetchall()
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
            if self._memory_mode:
                for r in self._mem_anomalies:
                    if r["alert_id"] == alert_id:
                        r["resolved"] = True
                        return {"alert_id": alert_id, "resolved": True}
                return None
            self._ensure_connected()
            with self._conn.cursor() as cur:
                cur.execute("SELECT alert_id FROM anomalies WHERE alert_id = %s", (alert_id,))
                row = cur.fetchone()
                if not row:
                    return None
                cur.execute("UPDATE anomalies SET resolved = 1 WHERE alert_id = %s", (alert_id,))
            self._conn.commit()
            return {"alert_id": alert_id, "resolved": True}

    def add_calibration(self, baseline_fsr: List[int], note: Optional[str] = None) -> Dict[str, Any]:
        applied_at = utc_now_iso()
        with self._lock:
            if self._memory_mode:
                item = {
                    "calibration_id": len(self._mem_calibrations) + 1,
                    "baseline_fsr": baseline_fsr,
                    "note": note,
                    "applied_at": applied_at,
                }
                self._mem_calibrations.append(item)
                return {
                    "calibration_id": item["calibration_id"],
                    "baseline_fsr": baseline_fsr,
                    "applied_at": applied_at,
                }
            self._ensure_connected()
            with self._conn.cursor() as cur:
                cur.execute(
                    """
                    INSERT INTO calibrations (baseline_fsr, note, applied_at)
                    VALUES (%s, %s, %s)
                    """,
                    (json.dumps(baseline_fsr), note, applied_at),
                )
                calibration_id = cur.lastrowid
            self._conn.commit()
            return {
                "calibration_id": calibration_id,
                "baseline_fsr": baseline_fsr,
                "applied_at": applied_at,
            }

    def get_latest_calibration(self) -> Optional[Dict[str, Any]]:
        with self._lock:
            if self._memory_mode:
                return dict(self._mem_calibrations[-1]) if self._mem_calibrations else None
            self._ensure_connected()
            with self._conn.cursor() as cur:
                cur.execute(
                    "SELECT calibration_id, baseline_fsr, note, applied_at "
                    "FROM calibrations ORDER BY calibration_id DESC LIMIT 1"
                )
                row = cur.fetchone()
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
            if self._memory_mode:
                return dict(self._mem_thresholds)
            self._ensure_connected()
            with self._conn.cursor() as cur:
                cur.execute(
                    "SELECT max_safe_pressure, over_pressure_threshold, tolerance, sensitivity "
                    "FROM thresholds WHERE id = 1"
                )
                row = cur.fetchone()
            return dict(row) if row else dict(self._mem_thresholds)

    def update_thresholds(
        self,
        max_safe_pressure: int,
        over_pressure_threshold: int,
        tolerance: int,
        sensitivity: str,
    ) -> Dict[str, Any]:
        with self._lock:
            if self._memory_mode:
                self._mem_thresholds.update(
                    {
                        "max_safe_pressure": max_safe_pressure,
                        "over_pressure_threshold": over_pressure_threshold,
                        "tolerance": tolerance,
                        "sensitivity": sensitivity,
                    }
                )
                return dict(self._mem_thresholds)
            self._ensure_connected()
            with self._conn.cursor() as cur:
                cur.execute(
                    """
                    UPDATE thresholds
                    SET max_safe_pressure = %s, over_pressure_threshold = %s, tolerance = %s, sensitivity = %s
                    WHERE id = 1
                    """,
                    (max_safe_pressure, over_pressure_threshold, tolerance, sensitivity),
                )
            self._conn.commit()
            return self.get_thresholds()

    def close(self) -> None:
        with self._lock:
            if self._conn and self._conn.open:
                self._conn.close()
