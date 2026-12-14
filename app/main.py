import asyncio
import json
import logging
import time
from contextlib import asynccontextmanager
from datetime import datetime
from typing import Any, Dict, Optional, Set

from fastapi import FastAPI, HTTPException, Query, WebSocket, WebSocketDisconnect, status
from fastapi.middleware.cors import CORSMiddleware

from app.hardware import PneumaticHardwareController
from app.schemas import (
    AnomaliesResponse,
    AnomalyAckRequest,
    AnomalyAckResponse,
    AutoControlRequest,
    CalibrationRequest,
    CalibrationResponse,
    LatestSensorResponse,
    OverPressureThresholdRequest,
    PumpControlRequest,
    SensorPayload,
    SocketAdjustRequest,
    SocketAdjustResponse,
    SocketLogsResponse,
    SocketMode,
    SocketModeRequest,
    SocketModeResponse,
    SystemHealthResponse,
    ThresholdsRequest,
    ValveControlRequest,
)
from app.serial_reader import AsyncUARTReader
from app.store import UFitStore, utc_now_iso

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
)
logger = logging.getLogger(__name__)


class ConnectionManager:
    """WebSocket 클라이언트 연결 관리 및 타입별 이벤트 JSON 브로드캐스트."""

    def __init__(self) -> None:
        self.active_connections: Set[WebSocket] = set()

    async def connect(self, websocket: WebSocket) -> None:
        await websocket.accept()
        self.active_connections.add(websocket)

    def disconnect(self, websocket: WebSocket) -> None:
        self.active_connections.discard(websocket)

    async def broadcast_event(self, event_type: str, payload: Dict[str, Any]) -> None:
        if not self.active_connections:
            return
        envelope = {
            "type": event_type,
            "timestamp": utc_now_iso(),
            "payload": payload,
        }
        dead: list[WebSocket] = []
        for ws in list(self.active_connections):
            try:
                await ws.send_json(envelope)
            except Exception:
                dead.append(ws)
        for ws in dead:
            self.disconnect(ws)


ws_manager = ConnectionManager()
store: UFitStore
hardware: PneumaticHardwareController
uart_reader: AsyncUARTReader
event_queue: asyncio.Queue[tuple[str, Dict[str, Any]]]
main_loop: Optional[asyncio.AbstractEventLoop] = None


def _enqueue_ws_event(event_type: str, payload: Dict[str, Any]) -> None:
    if main_loop is not None and not main_loop.is_closed():
        main_loop.call_soon_threadsafe(event_queue.put_nowait, (event_type, payload))


async def _ws_telemetry_loop() -> None:
    """WS-01: 0.2초(5Hz) 주기로 실시간 센서 및 펌프/밸브 PWM 듀티·상태를 TELEMETRY 이벤트로 브로드캐스트."""
    while True:
        try:
            if ws_manager.active_connections and uart_reader.latest_data is not None:
                sensor = uart_reader.latest_data
                hw_status = hardware.get_status_dict()
                avg_p = int(sum(sensor.fsr) / len(sensor.fsr)) if sensor.fsr else 0
                await ws_manager.broadcast_event(
                    "TELEMETRY",
                    {
                        "fsr": sensor.fsr,
                        "raw_fsr": sensor.raw_fsr,
                        "volt": sensor.volt,
                        "imu": sensor.imu.model_dump(mode="json"),
                        "current_pressure": avg_p,
                        "mode": hw_status["mode"].value,
                        "state": hw_status["state"].value,
                        "pump_duty": hw_status["pump_duty"],
                        "pump_target_duty": hw_status["pump_target_duty"],
                        "valve_duty": hw_status["valve_duty"],
                        "buzzer_active": hw_status["buzzer_active"],
                        "emergency_stop_locked": hw_status["emergency_stop_locked"],
                        "esp32_connected": uart_reader.connected,
                    },
                )
            await asyncio.sleep(0.2)
        except asyncio.CancelledError:
            raise
        except Exception:
            logger.exception("WebSocket TELEMETRY 루프 오류")
            await asyncio.sleep(0.5)


async def _ws_event_dispatcher_loop() -> None:
    """WS-02/03/04: 이벤트 큐를 소비하여 즉시 WebSocket으로 브로드캐스트."""
    while True:
        try:
            event_type, payload = await event_queue.get()
            await ws_manager.broadcast_event(event_type, payload)
        except asyncio.CancelledError:
            raise
        except Exception:
            logger.exception("WebSocket 이벤트 디스패처 오류")


@asynccontextmanager
async def lifespan(app: FastAPI):
    global store, hardware, uart_reader, event_queue, main_loop

    main_loop = asyncio.get_running_loop()
    event_queue = asyncio.Queue()
    store = UFitStore()
    uart_reader_ref: list[Optional[AsyncUARTReader]] = [None]
    hardware = PneumaticHardwareController(
        store=store,
        on_event=_enqueue_ws_event,
        is_esp32_connected=lambda: bool(uart_reader_ref[0] and uart_reader_ref[0].connected),
    )

    def on_sensor_data(payload: SensorPayload) -> None:
        hardware.process_sensor_readings(payload.fsr, tact_switch=payload.tact_switch)

    def on_connection_change(connected: bool, port: Optional[str]) -> None:
        hw_status = hardware.get_status_dict()
        _enqueue_ws_event(
            "SYSTEM_STATUS",
            {
                "esp32_connected": connected,
                "mode": hw_status["mode"].value,
                "state": hw_status["state"].value,
                "pump_duty": hw_status["pump_duty"],
                "pump_target_duty": hw_status["pump_target_duty"],
                "valve_duty": hw_status["valve_duty"],
                "buzzer_active": hw_status["buzzer_active"],
                "emergency_stop_locked": hw_status["emergency_stop_locked"],
                "reason": "UART_CONNECTED" if connected else "UART_DISCONNECTED",
            },
        )

    uart_reader = AsyncUARTReader(
        baudrate=115200,
        on_sensor_data=on_sensor_data,
        on_connection_change=on_connection_change,
    )
    uart_reader_ref[0] = uart_reader
    await uart_reader.start()

    telemetry_task = asyncio.create_task(_ws_telemetry_loop(), name="ws-telemetry-loop")
    dispatcher_task = asyncio.create_task(_ws_event_dispatcher_loop(), name="ws-event-dispatcher")
    logger.info("U:FIT 스마트 공압 소켓 제어 백엔드 기동 완료")

    try:
        yield
    finally:
        telemetry_task.cancel()
        dispatcher_task.cancel()
        for t in (telemetry_task, dispatcher_task):
            try:
                await t
            except asyncio.CancelledError:
                pass
        await uart_reader.stop()
        hardware.close()
        store.close()
        main_loop = None
        logger.info("U:FIT 스마트 공압 소켓 제어 백엔드 종료 완료")


app = FastAPI(
    title="U:FIT Smart Pneumatic Socket Control API",
    version="1.1.0",
    lifespan=lifespan,
)

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=False,
    allow_methods=["*"],
    allow_headers=["*"],
)


def _parse_iso(dt_str: str) -> datetime:
    return datetime.fromisoformat(dt_str.replace("Z", "+00:00"))


# --- 기본 헬스, 직접 공압 제어 & 비상정지 안전 API ---

@app.get("/health")
async def health_check() -> dict:
    return {"status": "ok"}


@app.get("/api/status")
async def get_status() -> dict:
    hw_status = hardware.get_status_dict()
    return {
        "uart_connected": uart_reader.connected,
        "uart_port": uart_reader.port_name,
        "last_serial_rx": uart_reader.last_rx_iso,
        "sensor": uart_reader.latest_data.model_dump(mode="json") if uart_reader.latest_data else None,
        "thresholds": store.get_thresholds(),
        "hardware": hw_status,
    }


@app.post("/api/control/pump")
async def control_pump(req: PumpControlRequest) -> dict:
    try:
        hw_status = hardware.set_pump_power(req.power)
    except PermissionError as exc:
        raise HTTPException(status_code=423, detail={"code": "EMERGENCY_STOP", "message": str(exc)})
    except ValueError as exc:
        raise HTTPException(status_code=400, detail={"code": "INVALID_POWER", "message": str(exc)})
    return {
        "ok": True,
        "pump_power": req.power,
        "pump_duty": hw_status["pump_duty"],
        "pump_target_duty": hw_status["pump_target_duty"],
        "status": hw_status,
    }


@app.post("/api/control/valve")
async def control_valve(req: ValveControlRequest) -> dict:
    try:
        hw_status = hardware.set_valve(req.open)
    except PermissionError as exc:
        raise HTTPException(status_code=423, detail={"code": "EMERGENCY_STOP", "message": str(exc)})
    return {
        "ok": True,
        "valve_open": hw_status["valve_open"],
        "valve_duty": hw_status["valve_duty"],
        "status": hw_status,
    }


@app.post("/api/control/auto")
async def control_auto(req: AutoControlRequest) -> dict:
    try:
        hw_status = hardware.set_auto_target(req.target_fsr)
    except PermissionError as exc:
        raise HTTPException(status_code=423, detail={"code": "EMERGENCY_STOP", "message": str(exc)})
    except ValueError:
        raise HTTPException(
            status_code=400,
            detail={"code": "PRESSURE_LIMIT_EXCEEDED", "message": "목표 FSR 값이 최대 안전 압력을 초과했습니다."},
        )
    await uart_reader.send_command({"cmd": "SET_MODE", "mode": SocketMode.AUTO.value})
    return {
        "ok": True,
        "mode": hw_status["mode"].value,
        "target_fsr": req.target_fsr,
        "status": hw_status,
    }


@app.put("/api/control/threshold")
async def update_overpressure_threshold(req: OverPressureThresholdRequest) -> dict:
    current = store.get_thresholds()
    max_safe = max(current["max_safe_pressure"], req.over_pressure_threshold)
    updated = store.update_thresholds(
        max_safe_pressure=max_safe,
        over_pressure_threshold=req.over_pressure_threshold,
        tolerance=current["tolerance"],
        sensitivity=current["sensitivity"],
    )
    return {"ok": True, "thresholds": updated}


@app.post("/api/emergency-stop")
async def emergency_stop() -> dict:
    hardware.trigger_emergency_stop("소프트웨어 비상정지 API 호출")
    return {"ok": True, "message": "비상정지 작동 완료", "status": hardware.get_status_dict()}


@app.post("/api/reset")
async def reset_system() -> dict:
    ok, msg = hardware.reset_emergency_stop()
    if not ok:
        raise HTTPException(status_code=409, detail=msg)
    return {"ok": True, "message": msg, "status": hardware.get_status_dict()}


# --- Notion API-01 ~ API-09 ---

@app.get("/api/v1/sensors/latest", response_model=LatestSensorResponse)
async def get_latest_sensors() -> LatestSensorResponse:
    if uart_reader.latest_data is None or uart_reader.last_rx_iso is None:
        raise HTTPException(status_code=404, detail={"code": "NO_SENSOR_DATA", "message": "수신된 센서 데이터가 없습니다."})
    return LatestSensorResponse(
        fsr=uart_reader.latest_data.fsr,
        imu=uart_reader.latest_data.imu,
        updated_at=uart_reader.last_rx_iso,
    )


@app.patch("/api/v1/socket/mode", response_model=SocketModeResponse)
async def update_socket_mode(req: SocketModeRequest) -> SocketModeResponse:
    try:
        mode = SocketMode(req.mode)
    except ValueError:
        raise HTTPException(status_code=400, detail={"code": "INVALID_MODE", "message": "AUTO 또는 MANUAL만 허용됩니다."})

    try:
        hardware.set_mode(mode, reason="API_MODE_CHANGE")
    except PermissionError as exc:
        raise HTTPException(status_code=423, detail={"code": "EMERGENCY_STOP", "message": str(exc)})

    await uart_reader.send_command({"cmd": "SET_MODE", "mode": mode.value})
    return SocketModeResponse(mode=mode, changed_at=utc_now_iso())


@app.post("/api/v1/socket/adjust", response_model=SocketAdjustResponse, status_code=status.HTTP_202_ACCEPTED)
async def adjust_socket(req: SocketAdjustRequest) -> SocketAdjustResponse:
    try:
        cmd_id, cmd_status = hardware.start_manual_adjust(req.action, req.target_pressure)
    except PermissionError as exc:
        raise HTTPException(status_code=423, detail={"code": "EMERGENCY_STOP", "message": str(exc)})
    except RuntimeError:
        raise HTTPException(status_code=409, detail={"code": "AUTO_MODE_ACTIVE", "message": "자동 모드 중에는 수동 조작을 할 수 없습니다."})
    except ValueError:
        raise HTTPException(status_code=400, detail={"code": "PRESSURE_LIMIT_EXCEEDED", "message": "안전 최대 압력을 초과했습니다."})

    return SocketAdjustResponse(
        command_id=cmd_id,
        status=cmd_status,
        target_pressure=req.target_pressure,
    )


@app.get("/api/v1/socket/logs", response_model=SocketLogsResponse)
async def get_socket_logs(
    from_dt: Optional[str] = Query(default=None, alias="from"),
    to_dt: Optional[str] = Query(default=None, alias="to"),
    limit: int = Query(default=50, ge=1, le=500),
) -> SocketLogsResponse:
    try:
        parsed_from = _parse_iso(from_dt) if from_dt else None
        parsed_to = _parse_iso(to_dt) if to_dt else None
        if parsed_from and parsed_to and parsed_from > parsed_to:
            raise ValueError("from > to")
    except ValueError:
        raise HTTPException(status_code=400, detail={"code": "INVALID_DATE_RANGE", "message": "조회 기간 파라미터가 올바르지 않습니다."})

    items = store.get_socket_logs(from_iso=from_dt, to_iso=to_dt, limit=limit)
    return SocketLogsResponse(items=items)


@app.get("/api/v1/anomalies", response_model=AnomaliesResponse)
async def get_anomalies(
    status_filter: Optional[str] = Query(default=None, alias="status"),
    limit: int = Query(default=20, ge=1, le=200),
) -> AnomaliesResponse:
    if status_filter not in (None, "UNRESOLVED", "RESOLVED"):
        raise HTTPException(status_code=400, detail={"code": "INVALID_STATUS_FILTER", "message": "UNRESOLVED 또는 RESOLVED만 허용됩니다."})
    items = store.get_anomalies(status=status_filter, limit=limit)
    return AnomaliesResponse(items=items)


@app.patch("/api/v1/anomalies/{alert_id}/ack", response_model=AnomalyAckResponse)
async def ack_anomaly(alert_id: int, req: AnomalyAckRequest) -> AnomalyAckResponse:
    updated = store.ack_anomaly(alert_id)
    if updated is None:
        raise HTTPException(status_code=404, detail={"code": "ALERT_NOT_FOUND", "message": "존재하지 않는 경고 ID입니다."})

    buzzer_muted = False
    if req.mute_buzzer:
        hardware.mute_buzzer()
        await uart_reader.send_command({"cmd": "MUTE_BUZZER"})
        buzzer_muted = True

    return AnomalyAckResponse(alert_id=alert_id, resolved=True, buzzer_muted=buzzer_muted)


@app.post("/api/v1/calibration", response_model=CalibrationResponse, status_code=status.HTTP_201_CREATED)
async def create_calibration(req: CalibrationRequest) -> CalibrationResponse:
    if len(req.baseline_fsr) not in (3, 4):
        raise HTTPException(status_code=400, detail={"code": "INVALID_CHANNEL_COUNT", "message": "3채널 또는 4채널 FSR 데이터가 필요합니다."})

    saved = store.add_calibration(req.baseline_fsr, note=req.note)
    hardware.set_calibration_target(req.baseline_fsr)
    return CalibrationResponse(**saved)


@app.get("/api/v1/calibration/thresholds")
async def get_thresholds() -> dict:
    return store.get_thresholds()


@app.put("/api/v1/calibration/thresholds")
async def update_thresholds(req: ThresholdsRequest) -> dict:
    if req.over_pressure_threshold > req.max_safe_pressure:
        raise HTTPException(
            status_code=422,
            detail={"code": "UNPROCESSABLE_THRESHOLD", "message": "경고 임계치가 최대 안전 압력보다 높을 수 없습니다."},
        )
    updated = store.update_thresholds(
        max_safe_pressure=req.max_safe_pressure,
        over_pressure_threshold=req.over_pressure_threshold,
        tolerance=req.tolerance,
        sensitivity=req.sensitivity.value,
    )
    return {"updated": True, "thresholds": updated}


@app.get("/api/v1/system/health", response_model=SystemHealthResponse)
async def get_system_health() -> SystemHealthResponse:
    rx_timed_out = (
        uart_reader.last_rx_timestamp is not None
        and (time.time() - uart_reader.last_rx_timestamp) > 5.0
    )
    if not uart_reader.connected or rx_timed_out:
        raise HTTPException(
            status_code=503,
            detail={"code": "DEVICE_OFFLINE", "message": "ESP32 UART 시리얼 연결이 오프라인 상태입니다."},
        )

    hw_status = hardware.get_status_dict()
    battery_v = uart_reader.latest_data.battery_voltage if uart_reader.latest_data else None
    actuator_status = "EMERGENCY_STOP" if hw_status["emergency_stop_locked"] else "READY"

    return SystemHealthResponse(
        uart_connected=uart_reader.connected,
        uart_port=uart_reader.port_name,
        last_serial_rx=uart_reader.last_rx_iso,
        actuator_status=actuator_status,
        battery_voltage=battery_v,
        gpio_backend=hw_status["gpio_backend"],
        state=hw_status["state"],
        mode=hw_status["mode"],
        emergency_stop_locked=hw_status["emergency_stop_locked"],
    )


@app.websocket("/ws/stream")
async def websocket_stream(websocket: WebSocket) -> None:
    await ws_manager.connect(websocket)
    try:
        hw_status = hardware.get_status_dict()
        await websocket.send_json(
            {
                "type": "SYSTEM_STATUS",
                "timestamp": utc_now_iso(),
                "payload": {
                    "esp32_connected": uart_reader.connected,
                    "mode": hw_status["mode"].value,
                    "state": hw_status["state"].value,
                    "pump_duty": hw_status["pump_duty"],
                    "pump_target_duty": hw_status["pump_target_duty"],
                    "valve_duty": hw_status["valve_duty"],
                    "buzzer_active": hw_status["buzzer_active"],
                    "emergency_stop_locked": hw_status["emergency_stop_locked"],
                    "reason": "WS_CONNECTED",
                },
            }
        )
        while True:
            raw_msg = await websocket.receive_text()
            try:
                cmd = json.loads(raw_msg)
            except json.JSONDecodeError:
                await websocket.send_json(
                    {
                        "type": "COMMAND_ERROR",
                        "timestamp": utc_now_iso(),
                        "payload": {"message": "유효한 JSON 형식이 아닙니다."},
                    }
                )
                continue

            if not isinstance(cmd, dict):
                continue

            action = cmd.get("action")
            try:
                if action == "emergency_stop":
                    hardware.trigger_emergency_stop("WebSocket 비상정지 명령 수신")
                elif action == "reset":
                    ok, msg = hardware.reset_emergency_stop()
                    if not ok:
                        raise ValueError(msg)
                elif action == "pump":
                    raw_power = cmd.get("power")
                    if isinstance(raw_power, bool) or not isinstance(raw_power, (int, float)):
                        raise ValueError("power는 0.0 ~ 1.0 범위의 숫자여야 합니다.")
                    hardware.set_pump_power(float(raw_power))
                elif action == "valve":
                    raw_open = cmd.get("open")
                    if not isinstance(raw_open, bool):
                        raise ValueError("open은 boolean(true/false) 값이어야 합니다.")
                    hardware.set_valve(raw_open)
                elif action == "auto":
                    raw_target = cmd.get("target_fsr")
                    if isinstance(raw_target, bool) or not isinstance(raw_target, int):
                        raise ValueError("target_fsr는 정수여야 합니다.")
                    hardware.set_auto_target(raw_target)
                elif action == "ping":
                    await websocket.send_json(
                        {"type": "PONG", "timestamp": utc_now_iso(), "payload": {}}
                    )
                else:
                    await websocket.send_json(
                        {
                            "type": "COMMAND_ERROR",
                            "timestamp": utc_now_iso(),
                            "payload": {"action": action, "message": f"지원하지 않는 명령입니다: {action}"},
                        }
                    )
            except (PermissionError, ValueError, KeyError, TypeError) as exc:
                await websocket.send_json(
                    {
                        "type": "COMMAND_ERROR",
                        "timestamp": utc_now_iso(),
                        "payload": {"action": action, "message": str(exc)},
                    }
                )
    except WebSocketDisconnect:
        ws_manager.disconnect(websocket)
    except Exception:
        ws_manager.disconnect(websocket)
