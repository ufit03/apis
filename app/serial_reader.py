import asyncio
import json
import logging
import os
import time
from typing import Callable, Optional

import serial
import serial.tools.list_ports

from app.schemas import SensorPayload

logger = logging.getLogger(__name__)

PREFERRED_PORTS = ("/dev/ttyUSB0", "/dev/ttyACM0")


class AsyncSerialReader:
    """ESP32 USB 시리얼 데이터를 비동기로 수신하고 연결 끊김 시 자동 재연결하는 백그라운드 리더."""

    def __init__(
        self,
        baudrate: int = 115200,
        on_sensor_data: Optional[Callable[[SensorPayload], None]] = None,
    ) -> None:
        self.baudrate = baudrate
        self.on_sensor_data = on_sensor_data

        self.connected: bool = False
        self.port_name: Optional[str] = None
        self.latest_data: SensorPayload = SensorPayload()
        self.last_timestamp: Optional[float] = None

        self._running: bool = False
        self._task: Optional[asyncio.Task] = None

    def _discover_port(self) -> Optional[str]:
        """우선 포트(/dev/ttyUSB0, /dev/ttyACM0) 확인 후 시스템의 USB 시리얼 포트 탐색."""
        for candidate in PREFERRED_PORTS:
            if os.path.exists(candidate):
                return candidate

        for port in serial.tools.list_ports.comports():
            dev = port.device
            if any(token in dev for token in ("ttyUSB", "ttyACM", "usbserial", "usbmodem")):
                return dev
        return None

    async def start(self) -> None:
        if self._running:
            return
        self._running = True
        self._task = asyncio.create_task(self._run_loop(), name="esp32-serial-reader")
        logger.info("ESP32 비동기 시리얼 리더 태스크 시작 (baud=%d)", self.baudrate)

    async def stop(self) -> None:
        self._running = False
        if self._task:
            self._task.cancel()
            try:
                await self._task
            except asyncio.CancelledError:
                pass
            self._task = None

    async def _run_loop(self) -> None:
        """포트 탐색 -> 연결 -> 라인 단위 JSON 파싱 -> 오류 시 재연결 루프."""
        while self._running:
            port = self._discover_port()
            if not port:
                self.connected = False
                self.port_name = None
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
                self.connected = True
                self.port_name = port
                logger.info("ESP32 시리얼 포트 연결 성공: %s", port)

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
                    logger.warning("ESP32 시리얼 연결 끊김 (%s): %s. 재연결 대기...", port, exc)
                self.connected = False
                self.port_name = None
                await asyncio.sleep(2.0)
            except Exception:
                logger.exception("시리얼 리더 예기치 않은 오류. 재시도합니다.")
                self.connected = False
                self.port_name = None
                await asyncio.sleep(2.0)
            finally:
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
            payload = SensorPayload.model_validate(payload_dict)
            self.latest_data = payload
            self.last_timestamp = time.time()
            if self.on_sensor_data:
                self.on_sensor_data(payload)
        except json.JSONDecodeError:
            logger.debug("유효하지 않은 JSON 시리얼 라인 무시: %s", line)
        except Exception as exc:
            logger.debug("시리얼 페이로드 파싱 오류: %s", exc)
