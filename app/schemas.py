from enum import Enum
from typing import Any, Dict, Optional
from pydantic import BaseModel, ConfigDict, Field, model_validator


class SystemState(str, Enum):
    IDLE = "IDLE"
    INFLATING = "INFLATING"
    HOLDING = "HOLDING"
    DEFLATING = "DEFLATING"
    EMERGENCY_STOP = "EMERGENCY_STOP"


class SensorPayload(BaseModel):
    """ESP32 시리얼 JSON 페이로드 (io32, mpu6050 등 추가 필드 유연 허용)."""
    model_config = ConfigDict(extra="allow")

    fsr: Dict[str, int] = Field(default_factory=lambda: {"io33": 0, "io34": 0, "io35": 0})
    volt: Dict[str, float] = Field(default_factory=lambda: {"io33": 0.0, "io34": 0.0, "io35": 0.0})
    mpu6050: Optional[Dict[str, Any]] = None


class PumpControlRequest(BaseModel):
    power: Optional[float] = Field(default=None, ge=0.0, le=1.0, description="펌프 PWM 출력 (0.0 ~ 1.0)")
    on: Optional[bool] = Field(default=None, description="펌프 단순 On/Off (power 미지정 시 사용)")

    @model_validator(mode="after")
    def validate_fields(self) -> "PumpControlRequest":
        if self.power is None and self.on is None:
            raise ValueError("power 또는 on 중 하나는 반드시 지정해야 합니다.")
        return self

    def resolved_power(self) -> float:
        if self.power is not None:
            return self.power
        return 1.0 if self.on else 0.0


class ValveControlRequest(BaseModel):
    open: bool = Field(..., description="솔레노이드 밸브 열림(배기) 여부")


class AutoModeRequest(BaseModel):
    enabled: bool = Field(..., description="자동 압력 유지 모드 활성화 여부")
    target_fsr: Optional[int] = Field(default=None, ge=0, le=4095, description="목표 FSR 압력값")
    hysteresis: int = Field(default=80, ge=10, le=1000, description="히스테리시스 허용 오차")


class OverpressureThresholdRequest(BaseModel):
    threshold: int = Field(..., ge=100, le=4095, description="과압 보호 임계값 (기본값: 3500)")


class SystemStatusSnapshot(BaseModel):
    state: SystemState
    pump_power: float
    valve_open: bool
    buzzer_active: bool
    emergency_stop_locked: bool
    estop_button_pressed: bool
    auto_mode: bool
    target_fsr: Optional[int]
    overpressure_threshold: int
    serial_connected: bool
    serial_port: Optional[str]
    gpio_backend: str
    sensor_data: SensorPayload
    last_sensor_timestamp: Optional[float]
    message: Optional[str] = None
