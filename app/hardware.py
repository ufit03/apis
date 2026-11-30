import logging
import threading
import time
from typing import Any, Callable, Dict, List, Optional

from gpiozero import Button, Device, DigitalOutputDevice, PWMOutputDevice

from app.schemas import AdjustAction, SensitivityLevel, SocketMode, SystemState
from app.store import UFitStore

logger = logging.getLogger(__name__)

# 핀맵 정의 (BCM 번호 기준)
PIN_PUMP_PWM = 17      # 물리 핀 11: 에어 펌프 (PWM)
PIN_VALVE = 27         # 물리 핀 13: 솔레노이드 밸브 (Active-HIGH, On 시 배기)
PIN_ESTOP_BTN = 22     # 물리 핀 15: 비상정지 버튼 (내부 풀업, GND 연결 시 눌림)
PIN_BUZZER = 23        # 물리 핀 16: 능동 부저

SENSITIVITY_MIN_PWM = {
    SensitivityLevel.LOW.value: 0.30,
    SensitivityLevel.MEDIUM.value: 0.45,
    SensitivityLevel.HIGH.value: 0.65,
}


def _init_pin_factory() -> str:
    """Raspberry Pi OS Bookworm+ 환경의 lgpio 팩토리를 우선 사용하고, 비-RPi 환경에서는 MockPWMPin으로 폴백."""
    try:
        from gpiozero.pins.lgpio import LGPIOFactory
        Device.pin_factory = LGPIOFactory()
        logger.info("GPIO 백엔드 초기화 완료: LGPIOFactory")
        return "lgpio"
    except Exception as exc:
        from gpiozero.pins.mock import MockFactory, MockPWMPin
        Device.pin_factory = MockFactory(pin_class=MockPWMPin)
        logger.warning("lgpio 초기화 실패(%s) -> 개발/테스트용 MockFactory(MockPWMPin)로 동작합니다.", exc)
        return "mock"


class PneumaticHardwareController:
    """공압 액추에이터, 비상정지 인터락, 과압 보호 및 AUTO/MANUAL 피팅을 제어하는 하드웨어 컨트롤러."""

    def __init__(
        self,
        store: UFitStore,
        on_event: Optional[Callable[[str, Dict[str, Any]], None]] = None,
    ) -> None:
        self._lock = threading.RLock()
        self.store = store
        self._on_event = on_event
        self.gpio_backend = _init_pin_factory()

        # 액추에이터 및 안전 장치 초기화
        self.pump = PWMOutputDevice(PIN_PUMP_PWM, initial_value=0.0, frequency=1000)
        self.valve = DigitalOutputDevice(PIN_VALVE, active_high=True, initial_value=False)
        self.buzzer = DigitalOutputDevice(PIN_BUZZER, active_high=True, initial_value=False)
        self.estop_button = Button(PIN_ESTOP_BTN, pull_up=True, bounce_time=0.05)

        self._state: SystemState = SystemState.IDLE
        self._mode: SocketMode = SocketMode.MANUAL
        self._emergency_locked: bool = False
        self._target_pressure: Optional[int] = None
        self._manual_command: Optional[Dict[str, Any]] = None
        self._command_seq: int = 0
        self._last_avg_pressure: int = 0
        self._last_overpressure_alert_ts: float = 0.0
        self._prev_tact_switch: bool = False
        self._last_message: Optional[str] = None

        # 저장된 캘리브레이션이 있으면 초기 목표 압력으로 로드
        latest_cal = self.store.get_latest_calibration()
        if latest_cal and latest_cal.get("baseline_fsr"):
            vals = latest_cal["baseline_fsr"]
            self._target_pressure = int(sum(vals) / len(vals))

        # 하드웨어 비상정지 인터럽트 등록 (최우선 순위)
        self.estop_button.when_pressed = self._handle_hardware_estop
        if self.estop_button.is_pressed:
            self.trigger_emergency_stop("부팅 시 비상정지 버튼 눌림 감지")

    def _emit(self, event_type: str, payload: Dict[str, Any]) -> None:
        if self._on_event:
            try:
                self._on_event(event_type, payload)
            except Exception:
                logger.exception("이벤트 콜백 실행 중 오류 (%s)", event_type)

    def _handle_hardware_estop(self) -> None:
        self.trigger_emergency_stop("하드웨어 비상정지 버튼(GPIO 22) 작동")

    def trigger_emergency_stop(self, reason: str = "비상정지 작동") -> None:
        """즉시 펌프 정지, 밸브 개방(배기), 부저 울림 및 시스템 잠금."""
        with self._lock:
            self.pump.value = 0.0
            self.valve.on()
            self.buzzer.on()
            self._emergency_locked = True
            self._mode = SocketMode.MANUAL
            self._manual_command = None
            self._state = SystemState.EMERGENCY_STOP
            self._last_message = reason
            logger.critical("EMERGENCY STOP: %s", reason)

        self._emit(
            "SYSTEM_STATUS",
            {
                "esp32_connected": True,
                "mode": self._mode.value,
                "reason": "EMERGENCY_STOP",
            },
        )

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
            self._manual_command = None
            self._state = SystemState.IDLE
            self._last_message = "비상정지 해제 및 시스템 초기화 완료"
            logger.info("비상정지 인터락 해제 완료")
            return True, self._last_message

    def set_mode(self, mode: SocketMode, reason: str = "API_MODE_CHANGE") -> None:
        with self._lock:
            if self._emergency_locked and mode == SocketMode.AUTO:
                raise PermissionError("EMERGENCY_STOP 상태에서는 AUTO 모드로 전환할 수 없습니다.")
            self._mode = mode
            self._manual_command = None
            if mode == SocketMode.MANUAL and not self._emergency_locked:
                self.pump.value = 0.0
                self.valve.off()
                self._state = SystemState.IDLE
            elif mode == SocketMode.AUTO and self._target_pressure is None:
                self._target_pressure = self._last_avg_pressure or 2000
            self._last_message = f"모드 전환: {mode.value}"

        self._emit(
            "SYSTEM_STATUS",
            {
                "esp32_connected": True,
                "mode": mode.value,
                "reason": reason,
            },
        )

    def start_manual_adjust(self, action: AdjustAction, target_pressure: int) -> tuple[int, str]:
        """API-03: 수동 압력/조임 조절 명령 실행."""
        with self._lock:
            if self._emergency_locked:
                raise PermissionError("EMERGENCY_STOP 상태입니다. /api/reset 후 조작하세요.")
            if self._mode == SocketMode.AUTO:
                raise RuntimeError("AUTO_MODE_ACTIVE")

            thresholds = self.store.get_thresholds()
            if target_pressure > thresholds["max_safe_pressure"]:
                raise ValueError("PRESSURE_LIMIT_EXCEEDED")

            self._command_seq += 1
            cmd_id = self._command_seq
            before_p = self._last_avg_pressure

            if action == AdjustAction.HOLD:
                self.pump.value = 0.0
                self.valve.off()
                self._state = SystemState.HOLDING
                self._manual_command = None
                self.store.add_socket_log("MANUAL", "HOLD", before_p, before_p)
                self._emit(
                    "SOCKET_ADJUSTED",
                    {
                        "action": "HOLD",
                        "before_pressure": before_p,
                        "after_pressure": before_p,
                        "trigger": "MANUAL",
                    },
                )
                return cmd_id, "COMPLETED"

            self._manual_command = {
                "command_id": cmd_id,
                "action": action.value,
                "target_pressure": target_pressure,
                "before_pressure": before_p,
            }

            if action == AdjustAction.INFLATE:
                self.valve.off()
                self.pump.value = 0.75
                self._state = SystemState.INFLATING
            elif action == AdjustAction.DEFLATE:
                self.pump.value = 0.0
                self.valve.on()
                self._state = SystemState.DEFLATING

            return cmd_id, "EXECUTING"

    def mute_buzzer(self) -> None:
        with self._lock:
            self.buzzer.off()

    def process_sensor_readings(self, fsr_list: List[int], tact_switch: Optional[bool] = None) -> None:
        """UART 센서 수신 시마다 과압 보호, 수동 목표 도달 확인, AUTO 피팅 루프 실행."""
        events_to_emit: list[tuple[str, Dict[str, Any]]] = []

        with self._lock:
            if not fsr_list:
                return

            avg_pressure = int(sum(fsr_list) / len(fsr_list))
            self._last_avg_pressure = avg_pressure
            max_fsr = max(fsr_list)
            max_channel = fsr_list.index(max_fsr) + 1

            # 물리 택트 스위치 에지 감지 -> AUTO/MANUAL 토글
            if tact_switch is True and not self._prev_tact_switch and not self._emergency_locked:
                new_mode = SocketMode.MANUAL if self._mode == SocketMode.AUTO else SocketMode.AUTO
                self._mode = new_mode
                self._manual_command = None
                if new_mode == SocketMode.MANUAL:
                    self.pump.value = 0.0
                    self.valve.off()
                    self._state = SystemState.IDLE
                elif self._target_pressure is None:
                    self._target_pressure = avg_pressure or 2000
                events_to_emit.append(
                    (
                        "SYSTEM_STATUS",
                        {
                            "esp32_connected": True,
                            "mode": new_mode.value,
                            "reason": "TACT_SWITCH_PRESSED",
                        },
                    )
                )
            if tact_switch is not None:
                self._prev_tact_switch = tact_switch

            thresholds = self.store.get_thresholds()
            over_thresh = thresholds["over_pressure_threshold"]
            tolerance = thresholds["tolerance"]
            sensitivity = thresholds["sensitivity"]

            # 1. 과압 보호 (Auto-Relief) — 최우선 안전 로직
            if max_fsr > over_thresh:
                was_active = self.pump.value > 0.0 or not self.valve.value or self._mode == SocketMode.AUTO
                self.pump.value = 0.0
                self.valve.on()
                self._manual_command = None
                if self._mode == SocketMode.AUTO:
                    self._mode = SocketMode.MANUAL
                if not self._emergency_locked:
                    self._state = SystemState.DEFLATING

                now = time.time()
                if was_active or (now - self._last_overpressure_alert_ts > 3.0):
                    self._last_overpressure_alert_ts = now
                    self.buzzer.on()
                    msg = f"{max_channel}번 센서 부위 과압 감지 (측정치 {max_fsr} > 임계치 {over_thresh})"
                    alert = self.store.add_anomaly("OVER_PRESSURE", "CRITICAL", max_channel, msg)
                    self.store.add_socket_log("AUTO_SAFETY", "DEFLATE", avg_pressure, over_thresh)
                    events_to_emit.append(
                        (
                            "ANOMALY_ALERT",
                            {
                                "alert_id": alert["alert_id"],
                                "category": "OVER_PRESSURE",
                                "severity": "CRITICAL",
                                "channel": max_channel,
                                "message": msg,
                                "buzzer_active": True,
                            },
                        )
                    )
                    events_to_emit.append(
                        (
                            "SOCKET_ADJUSTED",
                            {
                                "action": "DEFLATE",
                                "before_pressure": avg_pressure,
                                "after_pressure": over_thresh,
                                "trigger": "AUTO_SAFETY",
                            },
                        )
                    )
                    logger.warning("과압 보호 작동: %s", msg)
            elif not self._emergency_locked:
                # 2. 진행 중인 수동 명령 목표 도달 체크
                if self._manual_command is not None:
                    cmd = self._manual_command
                    target = cmd["target_pressure"]
                    action = cmd["action"]
                    reached = (
                        (action == "INFLATE" and avg_pressure >= target - tolerance)
                        or (action == "DEFLATE" and avg_pressure <= target + tolerance)
                    )
                    if reached:
                        self.pump.value = 0.0
                        self.valve.off()
                        self._state = SystemState.HOLDING
                        self.store.add_socket_log("MANUAL", action, cmd["before_pressure"], avg_pressure)
                        events_to_emit.append(
                            (
                                "SOCKET_ADJUSTED",
                                {
                                    "action": action,
                                    "before_pressure": cmd["before_pressure"],
                                    "after_pressure": avg_pressure,
                                    "trigger": "MANUAL",
                                },
                            )
                        )
                        self._manual_command = None

                # 3. AUTO 모드 폐루프 압력 유지
                elif self._mode == SocketMode.AUTO and self._target_pressure is not None:
                    low_bound = self._target_pressure - tolerance
                    high_bound = self._target_pressure + tolerance
                    min_pwm = SENSITIVITY_MIN_PWM.get(sensitivity, 0.45)

                    if avg_pressure < low_bound:
                        ratio = (self._target_pressure - avg_pressure) / max(1, self._target_pressure)
                        self.valve.off()
                        self.pump.value = round(min(1.0, max(min_pwm, ratio)), 2)
                        self._state = SystemState.INFLATING
                    elif avg_pressure > high_bound:
                        self.pump.value = 0.0
                        self.valve.on()
                        self._state = SystemState.DEFLATING
                    else:
                        if self._state in (SystemState.INFLATING, SystemState.DEFLATING):
                            prev_action = "INFLATE" if self._state == SystemState.INFLATING else "DEFLATE"
                            self.store.add_socket_log("AUTO", prev_action, self._target_pressure, avg_pressure)
                            events_to_emit.append(
                                (
                                    "SOCKET_ADJUSTED",
                                    {
                                        "action": prev_action,
                                        "before_pressure": self._target_pressure,
                                        "after_pressure": avg_pressure,
                                        "trigger": "AUTO",
                                    },
                                )
                            )
                        self.pump.value = 0.0
                        self.valve.off()
                        self._state = SystemState.HOLDING

        for event_type, payload in events_to_emit:
            self._emit(event_type, payload)

    def set_calibration_target(self, baseline_fsr: List[int]) -> None:
        with self._lock:
            self._target_pressure = int(sum(baseline_fsr) / len(baseline_fsr))

    def get_status_dict(self) -> Dict[str, Any]:
        with self._lock:
            return {
                "state": self._state,
                "mode": self._mode,
                "pump_power": round(float(self.pump.value), 3),
                "valve_open": bool(self.valve.value),
                "buzzer_active": bool(self.buzzer.value),
                "emergency_stop_locked": self._emergency_locked,
                "estop_button_pressed": bool(self.estop_button.is_pressed),
                "target_pressure": self._target_pressure,
                "last_avg_pressure": self._last_avg_pressure,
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
