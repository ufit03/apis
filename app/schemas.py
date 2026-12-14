from enum import Enum
from typing import Any, Dict, List, Optional
from pydantic import BaseModel, ConfigDict, Field


class SystemState(str, Enum):
    IDLE = "IDLE"
    INFLATING = "INFLATING"
    HOLDING = "HOLDING"
    DEFLATING = "DEFLATING"
    EMERGENCY_STOP = "EMERGENCY_STOP"


class SocketMode(str, Enum):
    AUTO = "AUTO"
    MANUAL = "MANUAL"


class AdjustAction(str, Enum):
    INFLATE = "INFLATE"
    DEFLATE = "DEFLATE"
    HOLD = "HOLD"


class SensitivityLevel(str, Enum):
    LOW = "LOW"
    MEDIUM = "MEDIUM"
    HIGH = "HIGH"


class ImuData(BaseModel):
    model_config = ConfigDict(extra="allow")

    pitch: float = 0.0
    roll: float = 0.0
    gait_symmetry: float = 100.0


class SensorPayload(BaseModel):
    """ESP32 UART JSON 페이로드 (io32, mpu6050 등 추가 필드 유연 허용)."""
    model_config = ConfigDict(extra="allow")

    fsr: List[int] = Field(default_factory=lambda: [0, 0, 0])
    raw_fsr: Dict[str, int] = Field(default_factory=dict)
    volt: Dict[str, float] = Field(default_factory=dict)
    imu: ImuData = Field(default_factory=ImuData)
    battery_voltage: Optional[float] = None
    tact_switch: Optional[bool] = None


# --- Notion API-01 ~ API-09 스키마 ---

class LatestSensorResponse(BaseModel):
    fsr: List[int]
    imu: ImuData
    updated_at: str


class SocketModeRequest(BaseModel):
    mode: str = Field(..., description="AUTO 또는 MANUAL")


class SocketModeResponse(BaseModel):
    mode: SocketMode
    changed_at: str


class SocketAdjustRequest(BaseModel):
    action: AdjustAction
    target_pressure: int = Field(..., ge=0, le=4095)


class SocketAdjustResponse(BaseModel):
    command_id: int
    status: str
    target_pressure: int


class SocketLogItem(BaseModel):
    log_id: int
    trigger: str
    action: str
    before_pressure: int
    after_pressure: int
    created_at: str


class SocketLogsResponse(BaseModel):
    items: List[SocketLogItem]


class AnomalyItem(BaseModel):
    alert_id: int
    category: str
    severity: str
    channel: int
    resolved: bool
    created_at: str


class AnomaliesResponse(BaseModel):
    items: List[AnomalyItem]


class AnomalyAckRequest(BaseModel):
    mute_buzzer: bool = True


class AnomalyAckResponse(BaseModel):
    alert_id: int
    resolved: bool
    buzzer_muted: bool


class CalibrationRequest(BaseModel):
    baseline_fsr: List[int]
    note: Optional[str] = None


class CalibrationResponse(BaseModel):
    calibration_id: int
    baseline_fsr: List[int]
    applied_at: str


class ThresholdsRequest(BaseModel):
    max_safe_pressure: int = Field(..., ge=100, le=4095)
    over_pressure_threshold: int = Field(..., ge=50, le=4095)
    tolerance: int = Field(default=80, ge=5, le=1000)
    sensitivity: SensitivityLevel = SensitivityLevel.MEDIUM


class PumpControlRequest(BaseModel):
    power: float = Field(..., ge=0.0, le=1.0, description="0.0 ~ 1.0 (내부적으로 0.42로 스케일링)")


class ValveControlRequest(BaseModel):
    open: bool = Field(..., description="true 시 0.42 듀티 개방, false 시 0.0 폐쇄")


class AutoControlRequest(BaseModel):
    target_fsr: int = Field(..., ge=0, le=4095, description="목표 FSR 압력값")


class OverPressureThresholdRequest(BaseModel):
    over_pressure_threshold: int = Field(..., ge=100, le=4095, description="과압 보호 임계값")


class SystemHealthResponse(BaseModel):
    uart_connected: bool
    uart_port: Optional[str]
    last_serial_rx: Optional[str]
    actuator_status: str
    battery_voltage: Optional[float]
    gpio_backend: str
    state: SystemState
    mode: SocketMode
    emergency_stop_locked: bool
