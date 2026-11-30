import asyncio
import logging
from contextlib import asynccontextmanager
from typing import Set

from fastapi import FastAPI, HTTPException, WebSocket, WebSocketDisconnect
from fastapi.middleware.cors import CORSMiddleware

from app.hardware import PneumaticHardwareController
from app.schemas import (
    AutoModeRequest,
    OverpressureThresholdRequest,
    PumpControlRequest,
    SensorPayload,
    SystemStatusSnapshot,
    ValveControlRequest,
)
from app.serial_reader import AsyncSerialReader

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
)
logger = logging.getLogger(__name__)


class ConnectionManager:
    """WebSocket 클라이언트 연결 관리 및 JSON 브로드캐스트."""

    def __init__(self) -> None:
        self.active_connections: Set[WebSocket] = set()

    async def connect(self, websocket: WebSocket) -> None:
        await websocket.accept()
        self.active_connections.add(websocket)

    def disconnect(self, websocket: WebSocket) -> None:
        self.active_connections.discard(websocket)

    async def broadcast_json(self, data: dict) -> None:
        dead: list[WebSocket] = []
        for ws in list(self.active_connections):
            try:
                await ws.send_json(data)
            except Exception:
                dead.append(ws)
        for ws in dead:
            self.disconnect(ws)


ws_manager = ConnectionManager()
hardware: PneumaticHardwareController
serial_reader: AsyncSerialReader


def build_status_snapshot() -> SystemStatusSnapshot:
    hw_state = hardware.get_state_dict()
    return SystemStatusSnapshot(
        **hw_state,
        serial_connected=serial_reader.connected,
        serial_port=serial_reader.port_name,
        sensor_data=serial_reader.latest_data,
        last_sensor_timestamp=serial_reader.last_timestamp,
    )


async def _ws_broadcast_loop() -> None:
    """50ms 주기로 WebSocket 클라이언트에 실시간 상태 브로드캐스트."""
    while True:
        try:
            if ws_manager.active_connections:
                snapshot = build_status_snapshot()
                await ws_manager.broadcast_json(snapshot.model_dump(mode="json"))
            await asyncio.sleep(0.05)
        except asyncio.CancelledError:
            raise
        except Exception:
            logger.exception("WebSocket 브로드캐스트 루프 오류")
            await asyncio.sleep(0.2)


@asynccontextmanager
async def lifespan(app: FastAPI):
    global hardware, serial_reader

    hardware = PneumaticHardwareController()

    def on_sensor_data(payload: SensorPayload) -> None:
        hardware.process_sensor_readings(payload.fsr)

    serial_reader = AsyncSerialReader(baudrate=115200, on_sensor_data=on_sensor_data)
    await serial_reader.start()

    broadcast_task = asyncio.create_task(_ws_broadcast_loop(), name="ws-broadcast-loop")
    logger.info("스마트 공압 소켓 제어 백엔드 기동 완료")

    try:
        yield
    finally:
        broadcast_task.cancel()
        try:
            await broadcast_task
        except asyncio.CancelledError:
            pass
        await serial_reader.stop()
        hardware.close()
        logger.info("스마트 공압 소켓 제어 백엔드 종료 완료")


app = FastAPI(
    title="Smart Pneumatic Socket Control API",
    version="1.0.0",
    lifespan=lifespan,
)

# 프론트엔드 연동을 위한 CORS 전체 허용
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)


@app.get("/health")
async def health_check() -> dict:
    return {"status": "ok"}


@app.get("/api/status", response_model=SystemStatusSnapshot)
async def get_status() -> SystemStatusSnapshot:
    return build_status_snapshot()


@app.post("/api/control/pump")
async def control_pump(req: PumpControlRequest) -> dict:
    ok, msg = hardware.set_pump(req.resolved_power())
    if not ok:
        raise HTTPException(status_code=423, detail=msg)
    return {"ok": True, "message": msg, "status": build_status_snapshot().model_dump(mode="json")}


@app.post("/api/control/valve")
async def control_valve(req: ValveControlRequest) -> dict:
    ok, msg = hardware.set_valve(req.open)
    if not ok:
        raise HTTPException(status_code=423, detail=msg)
    return {"ok": True, "message": msg, "status": build_status_snapshot().model_dump(mode="json")}


@app.post("/api/control/auto")
async def control_auto_mode(req: AutoModeRequest) -> dict:
    ok, msg = hardware.set_auto_mode(req.enabled, target_fsr=req.target_fsr, hysteresis=req.hysteresis)
    if not ok:
        raise HTTPException(status_code=400 if "target_fsr" in msg else 423, detail=msg)
    return {"ok": True, "message": msg, "status": build_status_snapshot().model_dump(mode="json")}


@app.post("/api/settings/overpressure")
async def set_overpressure_threshold(req: OverpressureThresholdRequest) -> dict:
    hardware.set_overpressure_threshold(req.threshold)
    return {"ok": True, "threshold": req.threshold, "status": build_status_snapshot().model_dump(mode="json")}


@app.post("/api/emergency-stop")
async def emergency_stop() -> dict:
    hardware.trigger_emergency_stop("소프트웨어 비상정지 API 호출")
    return {"ok": True, "message": "비상정지 작동 완료", "status": build_status_snapshot().model_dump(mode="json")}


@app.post("/api/reset")
async def reset_system() -> dict:
    ok, msg = hardware.reset_emergency_stop()
    if not ok:
        raise HTTPException(status_code=409, detail=msg)
    return {"ok": True, "message": msg, "status": build_status_snapshot().model_dump(mode="json")}


@app.websocket("/ws/stream")
async def websocket_stream(websocket: WebSocket) -> None:
    await ws_manager.connect(websocket)
    try:
        # 연결 즉시 현재 상태 스냅샷 전송
        await websocket.send_json(build_status_snapshot().model_dump(mode="json"))
        while True:
            # 클라이언트 연결 유지 및 ping/수신 대기
            await websocket.receive_text()
    except WebSocketDisconnect:
        ws_manager.disconnect(websocket)
    except Exception:
        ws_manager.disconnect(websocket)
