import logging
import threading
from typing import Callable, Optional

from gpiozero import Button, Device, DigitalOutputDevice, PWMOutputDevice

from app.schemas import SystemState

logger = logging.getLogger(__name__)

# 핀맵 정의 (BCM 번호 기준)
PIN_PUMP_PWM = 17      # 물리 핀 11: 에어 펌프 (PWM)
PIN_VALVE = 27         # 물리 핀 13: 솔레노이드 밸브 (Active-HIGH, On 시 배기)
PIN_ESTOP_BTN = 22     # 물리 핀 15: 비상정지 버튼 (내부 풀업, GND 연결 시 눌림)
PIN_BUZZER = 23        # 물리 핀 16: 능동 부저


def _init_pin_factory() -> str:
    """Raspberry Pi OS Bookworm+ 환경의 lgpio 팩토리를 우선 사용하고, 비-RPi 환경에서는 MockFactory로 폴백."""
    try:
        from gpiozero.pins.lgpio import LGPIOFactory
        Device.pin_factory = LGPIOFactory()
        logger.info("GPIO 백엔드 초기화 완료: LGPIOFactory")
        return "lgpio"
    except Exception as exc:
        from gpiozero.pins.mock import MockFactory, MockPWMPin
        Device.pin_factory = MockFactory(pin_class=MockPWMPin)
        logger.warning("lgpio 초기화 실패(%s) -> 개발/테스트용 MockFactory로 동작합니다.", exc)
        return "mock"


class PneumaticHardwareController:
    """공압 액추에이터, 비상정지 인터락, 부저를 스레드 안전하게 제어하는 하드웨어 컨트롤러."""

    def __init__(self, on_estop_callback: Optional[Callable[[], None]] = None) -> None:
        self._lock = threading.RLock()
        self.gpio_backend = _init_pin_factory()
        self._on_estop_callback = on_estop_callback

        # 액추에이터 및 안전 장치 초기화
        self.pump = PWMOutputDevice(PIN_PUMP_PWM, initial_value=0.0, frequency=1000)
        self.valve = DigitalOutputDevice(PIN_VALVE, active_high=True, initial_value=False)
        self.buzzer = DigitalOutputDevice(PIN_BUZZER, active_high=True, initial_value=False)
        self.estop_button = Button(PIN_ESTOP_BTN, pull_up=True, bounce_time=0.05)

        self._state: SystemState = SystemState.IDLE
        self._emergency_locked: bool = False
        self._auto_mode: bool = False
        self._target_fsr: Optional[int] = None
        self._auto_hysteresis: int = 80
        self._overpressure_threshold: int = 3500
        self._last_message: Optional[str] = None

        # 하드웨어 비상정지 인터럽트 등록 (최우선 순위)
        self.estop_button.when_pressed = self._handle_hardware_estop

        # 부팅 시 비상정지 버튼이 이미 눌려있는 경우 즉시 인터락 진입
        if self.estop_button.is_pressed:
            self.trigger_emergency_stop("부팅 시 비상정지 버튼 눌림 감지")

    def _handle_hardware_estop(self) -> None:
        self.trigger_emergency_stop("하드웨어 비상정지 버튼(GPIO 22) 작동")

    def trigger_emergency_stop(self, reason: str = "비상정지 작동") -> None:
        """즉시 펌프 정지, 밸브 개방(배기), 부저 울림 및 시스템 잠금."""
        with self._lock:
            self.pump.value = 0.0
            self.valve.on()
            self.buzzer.on()
            self._emergency_locked = True
            self._auto_mode = False
            self._state = SystemState.EMERGENCY_STOP
            self._last_message = reason
            logger.critical("EMERGENCY STOP: %s", reason)

        if self._on_estop_callback:
            try:
                self._on_estop_callback()
            except Exception:
                logger.exception("비상정지 콜백 실행 중 오류")

    def reset_emergency_stop(self) -> tuple[bool, str]:
        """명시적 리셋 API 호출 시 인터락 해제 (하드웨어 버튼이 눌려있으면 거부)."""
        with self._lock:
            if self.estop_button.is_pressed:
                msg = "하드웨어 비상정지 버튼(GPIO 22)이 아직 눌려 있어 리셋할 수 없습니다."
                self._last_message = msg
                return False, msg

            self.buzzer.off()
            self.valve.off()
            self.pump.value = 0.0
            self._emergency_locked = False
            self._auto_mode = False
            self._state = SystemState.IDLE
            self._last_message = "비상정지 해제 및 시스템 초기화 완료"
            logger.info("비상정지 인터락 해제 완료")
            return True, self._last_message

    def set_pump(self, power: float, *, from_auto: bool = False) -> tuple[bool, str]:
        """에어 펌프 PWM 출력 설정 (0.0 ~ 1.0). 비상정지 잠금 시 0.0 초과 출력 차단."""
        power = max(0.0, min(1.0, float(power)))
        with self._lock:
            if self._emergency_locked and power > 0.0:
                self.pump.value = 0.0
                return False, "EMERGENCY_STOP 상태입니다. POST /api/reset 호출 전까지 펌프를 켤 수 없습니다."

            if not from_auto:
                self._auto_mode = False

            self.pump.value = power
            if not self._emergency_locked:
                if power > 0.0:
                    # 펌프 가동 시 밸브가 열려있지 않으면 INFLATING
                    self._state = SystemState.DEFLATING if self.valve.value else SystemState.INFLATING
                else:
                    self._state = SystemState.DEFLATING if self.valve.value else SystemState.IDLE
            return True, f"펌프 출력 {power:.2f} 설정 완료"

    def set_valve(self, open_valve: bool, *, from_auto: bool = False) -> tuple[bool, str]:
        """솔레노이드 밸브 개폐 (True: 배기/감압, False: 닫힘/유지)."""
        with self._lock:
            if self._emergency_locked and not open_valve:
                return False, "EMERGENCY_STOP 상태에서는 밸브를 닫을 수 없습니다."

            if not from_auto:
                self._auto_mode = False

            if open_valve:
                self.valve.on()
            else:
                self.valve.off()

            if not self._emergency_locked:
                if open_valve:
                    self._state = SystemState.DEFLATING
                elif self.pump.value > 0.0:
                    self._state = SystemState.INFLATING
                else:
                    self._state = SystemState.HOLDING if self._auto_mode else SystemState.IDLE
            return True, f"솔레노이드 밸브 {'개방(배기)' if open_valve else '닫힘'} 설정 완료"

    def set_auto_mode(self, enabled: bool, target_fsr: Optional[int] = None, hysteresis: int = 80) -> tuple[bool, str]:
        """목표 FSR 압력 기반 폐루프 자동 제어 모드 설정."""
        with self._lock:
            if self._emergency_locked and enabled:
                return False, "EMERGENCY_STOP 상태에서는 자동 모드를 활성화할 수 없습니다."

            if enabled:
                if target_fsr is None and self._target_fsr is None:
                    return False, "자동 모드를 켜려면 target_fsr 값을 지정해야 합니다."
                if target_fsr is not None:
                    self._target_fsr = target_fsr
                self._auto_hysteresis = hysteresis
                self._auto_mode = True
                self._last_message = f"자동 압력 유지 모드 시작 (목표 FSR: {self._target_fsr})"
                return True, self._last_message
            else:
                self._auto_mode = False
                self.pump.value = 0.0
                self.valve.off()
                if not self._emergency_locked:
                    self._state = SystemState.IDLE
                self._last_message = "자동 모드 비활성화"
                return True, self._last_message

    def set_overpressure_threshold(self, threshold: int) -> None:
        with self._lock:
            self._overpressure_threshold = threshold
            self._last_message = f"과압 임계값 {threshold}로 변경"

    def process_sensor_readings(self, fsr_values: dict[str, int]) -> None:
        """센서 수신 시마다 과압 보호(Auto-Relief) 및 자동 압력 유지 루프 실행."""
        with self._lock:
            if not fsr_values:
                return

            max_fsr = max(fsr_values.values())

            # 1. 과압 보호 (Auto-Relief) — 비상정지 다음 최우선 안전 로직
            if max_fsr > self._overpressure_threshold:
                if self.pump.value > 0.0 or not self.valve.value or self._auto_mode:
                    self.pump.value = 0.0
                    self.valve.on()
                    self._auto_mode = False
                    if not self._emergency_locked:
                        self._state = SystemState.DEFLATING
                    self._last_message = (
                        f"과압 보호 작동! 최대 FSR({max_fsr}) > 임계값({self._overpressure_threshold}) -> 펌프 정지 및 배기"
                    )
                    logger.warning(self._last_message)
                return

            if self._emergency_locked:
                return

            # 2. 폐루프 자동 압력 유지 모드
            if self._auto_mode and self._target_fsr is not None:
                # 3채널 중 최대 압력(또는 유효 채널)을 기준으로 제어
                current_fsr = max_fsr
                low_bound = self._target_fsr - self._auto_hysteresis
                high_bound = self._target_fsr + self._auto_hysteresis

                if current_fsr < low_bound:
                    # 목표보다 낮으면 밸브 닫고 펌프 가동 (오차 비례 PWM)
                    error_ratio = min(1.0, max(0.35, (self._target_fsr - current_fsr) / max(1, self._target_fsr)))
                    self.valve.off()
                    self.pump.value = round(error_ratio, 2)
                    self._state = SystemState.INFLATING
                elif current_fsr > high_bound:
                    # 목표보다 높으면 펌프 정지하고 밸브 개방(감압)
                    self.pump.value = 0.0
                    self.valve.on()
                    self._state = SystemState.DEFLATING
                else:
                    # 목표 범위 내: 펌프 정지, 밸브 닫힘(압력 유지)
                    self.pump.value = 0.0
                    self.valve.off()
                    self._state = SystemState.HOLDING

    def get_state_dict(self) -> dict:
        with self._lock:
            return {
                "state": self._state,
                "pump_power": round(float(self.pump.value), 3),
                "valve_open": bool(self.valve.value),
                "buzzer_active": bool(self.buzzer.value),
                "emergency_stop_locked": self._emergency_locked,
                "estop_button_pressed": bool(self.estop_button.is_pressed),
                "auto_mode": self._auto_mode,
                "target_fsr": self._target_fsr,
                "overpressure_threshold": self._overpressure_threshold,
                "gpio_backend": self.gpio_backend,
                "message": self._last_message,
            }

    def close(self) -> None:
        with self._lock:
            self.pump.value = 0.0
            self.valve.off()
            self.buzzer.off()
            self.pump.close()
            self.valve.close()
            self.buzzer.close()
            self.estop_button.close()
