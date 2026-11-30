import asyncio
import json
import logging
import os
import time
from typing import Any, Callable, Dict, List, Optional

import serial
import serial.tools.list_ports

from app.schemas import ImuData, SensorPayload
from app.store import utc_now_iso

logger = logging.getLogger(__name__)

# Raspberry Pi 4B 하드웨어 UART 우선, USB 시리얼은 폴백으로 자동 탐색
PREFERRED_UART_PORTS = (
    "/dev/serial0",
    "/dev/ttyAMA0",
    "/dev/ttyS0",
    "/dev/ttyUSB0",
    "/dev/ttyACM0",
)


def _normalize_fsr(raw_fsr: Any) -> tuple[List[int], Dict[str, int]]:
    """dict({"io33":...}) 또는 list([..]) 형태의 FSR 데이터를 4채널 리스트로 정규화."""
    if isinstance(raw_fsr, list):
        vals = [int(v) for v in raw_fsr[:4]]
        while len(vals) < 4:
            vals.append(0)
        return vals, {f"ch{i}": v for i, v in enumerate(vals)}

    if isinstance(raw_fsr, dict):
        int_map = {str(k): int(v) for k, v in raw_fsr.items()}
        # io32, io33, io34, io35 순서 우선 매핑
        ordered_keys = ("io32", "io33", "io34", "io35")
        if any(k in int_map for k in ordered_keys):
            vals = [int_map.get(k, 0) for k in ordered_keys]
        else:
            vals = list(int_map.values())[:4]
            while len(vals) < 4:
                vals.append(0)
        return vals, int_map

    return [0, 0, 0, 0], {}


def _normalize_imu(payload_dict: Dict[str, Any]) -> ImuData:
    raw_imu = payload_dict.get("imu") or payload_dict.get("mpu6050")
    if isinstance(raw_imu, dict):
        return ImuData.model_validate(raw_imu)
    return ImuData()


class AsyncUARTReader:
    """ESP32 UART 시리얼 데이터를 비동기 RX/TX 처리하고 연결 끊김 시 자동 재연결하는 리더."""

    def __init__(
        self,
        baudrate: int = 115200,
        on_sensor_data: Optional[Callable[[SensorPayload], None]] = None,
        on_connection_change: Optional[Callable[[bool, Optional[str]], None]] = None,
    ) -> None:
        self.baudrate = baudrate
        self.on_sensor_data = on_sensor_data
        self.on_connection_change = on_connection_change

        self.connected: bool = False
        self.port_name: Optional[str] = None
        self.latest_data: Optional[SensorPayload] = None
        self.last_rx_timestamp: Optional[float] = None
        self.last_rx_iso: Optional[str] = None

        self._ser: Optional[serial.Serial] = None
        self._tx_lock = asyncio.Lock()
        self._running: bool = False
        self._task: Optional[asyncio.Task] = None

    def _discover_port(self) -> Optional[str]:
        """하드웨어 UART(/dev/serial0 등) 및 시스템 시리얼 포트를 자동 탐색."""
        for candidate in PREFERRED_UART_PORTS:
            if os.path.exists(candidate):
                return candidate

        for port in serial.tools.list_ports.comports():
            dev = port.device
            if any(token in dev for token in ("serial", "ttyAMA", "ttyS", "ttyUSB", "ttyACM", "usbserial", "usbmodem")):
                return dev
        return None

    async def start(self) -> None:
        if self._running:
            return
        self._running = True
        self._task = asyncio.create_task(self._run_loop(), name="esp32-uart-reader")
        logger.info("ESP32 비동기 UART 리더 태스크 시작 (baud=%d)", self.baudrate)

    async def stop(self) -> None:
        self._running = False
        if self._task:
            self._task.cancel()
            try:
                await self._task
            except asyncio.CancelledError:
                pass
            self._task = None

    async def send_command(self, command: Dict[str, Any]) -> bool:
        """RPi -> ESP32 UART TX 명령 전송 (예: SET_MODE, MUTE_BUZZER)."""
        async with self._tx_lock:
            if not self.connected or self._ser is None or not self._ser.is_open:
                logger.debug("UART 미연결 상태로 TX 명령 스킵: %s", command)
                return False
            try:
                line = (json.dumps(command, ensure_ascii=False) + "\n").encode("utf-8")
                await asyncio.to_thread(self._ser.write, line)
                await asyncio.to_thread(self._ser.flush)
                logger.info("UART TX 전송 완료 (%s): %s", self.port_name, command)
                return True
            except Exception as exc:
                logger.warning("UART TX 전송 실패: %s", exc)
                return False

    def _set_connection_state(self, connected: bool, port: Optional[str]) -> None:
        changed = self.connected != connected or self.port_name != port
        self.connected = connected
        self.port_name = port
        if changed and self.on_connection_change:
            try:
                self.on_connection_change(connected, port)
            except Exception:
                logger.exception("연결 상태 변경 콜백 오류")

    async def _run_loop(self) -> None:
        """포트 자동 탐색 -> UART 연결 -> 라인 단위 JSON RX -> 끊김 시 재연결 루프."""
        while self._running:
            port = self._discover_port()
            if not port:
                self._set_connection_state(False, None)
                await asyncio.sleep(2.0)
                continue

            ser: Optional[serial.Serial] = None
            try:
                ser = await asyncio.to_thread(
                    serial.Serial,
                    port=port,
                    baudrate=self.baudrate,
                    timeout=0.2,
                )
                self._ser = ser
                self._set_connection_state(True, port)
                logger.info("ESP32 UART 포트 연결 성공: %s", port)

                while self._running:
                    raw_line = await asyncio.to_thread(ser.readline)
                    if not raw_line:
                        await asyncio.sleep(0.01)
                        continue

                    line = raw_line.decode("utf-8", errors="ignore").strip()
                    if not line:
                        continue

                    self._parse_and_dispatch(line)

            except asyncio.CancelledError:
                raise
            except (serial.SerialException, OSError) as exc:
                if self.connected:
                    logger.warning("ESP32 UART 연결 끊김 (%s): %s. 재연결 대기...", port, exc)
                self._ser = None
                self._set_connection_state(False, None)
                await asyncio.sleep(2.0)
            except Exception:
                logger.exception("UART 리더 예기치 않은 오류. 재시도합니다.")
                self._ser = None
                self._set_connection_state(False, None)
                await asyncio.sleep(2.0)
            finally:
                self._ser = None
                if ser is not None and ser.is_open:
                    try:
                        await asyncio.to_thread(ser.close)
                    except Exception:
                        pass

    def _parse_and_dispatch(self, line: str) -> None:
        try:
            payload_dict = json.loads(line)
            if not isinstance(payload_dict, dict):
                return

            fsr_list, raw_fsr_map = _normalize_fsr(payload_dict.get("fsr"))
            imu_data = _normalize_imu(payload_dict)
            volt = payload_dict.get("volt") if isinstance(payload_dict.get("volt"), dict) else {}

            payload = SensorPayload(
                fsr=fsr_list,
                raw_fsr=raw_fsr_map,
                volt={str(k): float(v) for k, v in volt.items()},
                imu=imu_data,
                battery_voltage=payload_dict.get("battery_voltage"),
                tact_switch=payload_dict.get("tact_switch"),
            )
            self.latest_data = payload
            self.last_rx_timestamp = time.time()
            self.last_rx_iso = utc_now_iso()

            if self.on_sensor_data:
                self.on_sensor_data(payload)
        except json.JSONDecodeError:
            logger.debug("유효하지 않은 JSON UART 라인 무시: %s", line)
        except Exception as exc:
            logger.debug("UART 페이로드 파싱 오류: %s", exc)
