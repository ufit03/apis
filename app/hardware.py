import logging
import threading
import time
from typing import Any, Callable, Dict, List, Optional

from gpiozero import Device, DigitalOutputDevice, PWMOutputDevice

from app.schemas import AdjustAction, SensitivityLevel, SocketMode, SystemState
from app.store import UFitStore

logger = logging.getLogger(__name__)

# 핀맵 정의 (BCM 번호 기준) — GPIO 22는 미사용 (FE에서 비상정지/하드리셋 제어)
PIN_PUMP_PWM = 17      # 물리 핀 11: 에어 펌프 (PWMOutputDevice, 200Hz)
PIN_VALVE_PWM = 27     # 물리 핀 13: 솔레노이드 밸브 NO (PWMOutputDevice, 200Hz — 0.0=열림, 1.0=닫힘)
PIN_BUZZER = 23        # 물리 핀 16: 능동 부저 (DigitalOutputDevice)

# 12V 전원 + IRF520N 게이트 강하 고려 PWM 상한 및 킥스타트 상수
PWM_FREQUENCY = 200           # IRF520N 스위칭 손실 저감용 PWM 주파수 (200Hz)
MAX_SAFE_DUTY = 0.55          # 펌프 상시 최대 듀티 상한 (55%) — 절대 풀듀티(1.0) 인가 금지
VALVE_OPEN_DUTY = 0.0         # 솔레노이드 전원 차단 시 열림(배기, 발열 0)
VALVE_CLOSED_DUTY = 0.42      # 솔레노이드 DC 4.5V 정격 보호용 상시 유지 듀티 상한 (42%) — 절대 1.0 연속 인가 금지
KICKSTART_DUTY = 0.75         # 펌프/밸브 정지(0.0) -> 초기 기동/흡인용 0.1초 킥스타트 듀티
KICKSTART_DURATION_SEC = 0.1  # 킥스타트 유지 시간 (0.1초)
OVER_PRESSURE_DEBOUNCE_COUNT = 5  # 단일 ADC 노이즈 스파이크 방지용 연속 초과 횟수 (50ms * 5 = 250ms)

# AUTO 모드 감도별 최소 출력 비율 (0.0~1.0 정규화, 실제 듀티는 MAX_SAFE_DUTY로 스케일링)
SENSITIVITY_MIN_POWER = {
    SensitivityLevel.LOW.value: 0.80,
    SensitivityLevel.MEDIUM.value: 0.90,
    SensitivityLevel.HIGH.value: 1.00,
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
    """공압 액추에이터(4.5V PWM 클램핑 + 킥스타트), 소프트웨어 비상정지 인터락, 과압 보호 및 AUTO/MANUAL 피팅 컨트롤러."""

    def __init__(
        self,
        store: UFitStore,
        on_event: Optional[Callable[[str, Dict[str, Any]], None]] = None,
        is_esp32_connected: Optional[Callable[[], bool]] = None,
    ) -> None:
        self._lock = threading.RLock()
        self.store = store
        self._on_event = on_event
        self._is_esp32_connected = is_esp32_connected
        self.gpio_backend = _init_pin_factory()

        # 액추에이터 및 알림 장치 초기화 (펌프/밸브 모두 PWMOutputDevice, .on() 호출 금지)
        self.pump = PWMOutputDevice(PIN_PUMP_PWM, initial_value=0.0, frequency=PWM_FREQUENCY)
        self.valve = PWMOutputDevice(PIN_VALVE_PWM, initial_value=0.0, frequency=PWM_FREQUENCY)
        self.buzzer = DigitalOutputDevice(PIN_BUZZER, active_high=True, initial_value=False)

        self._state: SystemState = SystemState.IDLE
        self._mode: SocketMode = SocketMode.MANUAL
        self._emergency_locked: bool = False
        self._auto_relief_active: bool = False
        self._target_pressure: Optional[int] = None
        self._manual_command: Optional[Dict[str, Any]] = None
        self._command_seq: int = 0
        self._last_avg_pressure: int = 0
        self._last_overpressure_alert_ts: float = 0.0
        self._overpressure_streak: int = 0
        self._prev_tact_switch: bool = False
        self._last_message: Optional[str] = None

        # 펌프/밸브 킥스타트 상태 관리
        self._pump_target_duty: float = 0.0
        self._kickstart_timer: Optional[threading.Timer] = None
        self._kickstart_gen: int = 0
        self._kickstart_active: bool = False
        self._valve_target_duty: float = 0.0
        self._valve_kickstart_timer: Optional[threading.Timer] = None
        self._valve_kickstart_gen: int = 0
        self._valve_kickstart_active: bool = False

        # 저장된 캘리브레이션이 있으면 초기 목표 압력으로 로드
        latest_cal = self.store.get_latest_calibration()
        if latest_cal and latest_cal.get("baseline_fsr"):
            vals = latest_cal["baseline_fsr"]
            self._target_pressure = int(sum(vals) / len(vals))

    # --- 저수준 안전 PWM 출력 헬퍼 (반드시 self._lock 내부에서 호출) ---

    def _cancel_kickstart_locked(self) -> None:
        self._kickstart_gen += 1
        self._kickstart_active = False
        if self._kickstart_timer is not None:
            self._kickstart_timer.cancel()
            self._kickstart_timer = None

    def _finish_kickstart(self, gen: int) -> None:
        status_payload: Optional[Dict[str, Any]] = None
        with self._lock:
            if self._kickstart_gen != gen:
                return
            self._kickstart_active = False
            self._kickstart_timer = None
            if self._emergency_locked or self._pump_target_duty <= 0.0:
                self.pump.value = 0.0
            else:
                self.pump.value = self._pump_target_duty
                status_payload = self._emit_status_locked("PUMP_KICKSTART_COMPLETE")
        if status_payload is not None:
            self._emit("SYSTEM_STATUS", status_payload)

    def _set_pump_duty_locked(self, duty: float) -> None:
        """펌프 PWM 듀티를 [0.0, MAX_SAFE_DUTY]로 엄격히 클램핑하고 정지->기동 시 0.1초 0.75 킥스타트 적용."""
        clamped = round(max(0.0, min(MAX_SAFE_DUTY, float(duty))), 4)

        if clamped <= 0.0:
            self._cancel_kickstart_locked()
            self._pump_target_duty = 0.0
            self.pump.value = 0.0
            return

        if self._emergency_locked:
            self._cancel_kickstart_locked()
            self._pump_target_duty = 0.0
            self.pump.value = 0.0
            return

        was_stopped = self._pump_target_duty <= 0.0 and not self._kickstart_active
        self._pump_target_duty = clamped

        if was_stopped:
            self._cancel_kickstart_locked()
            gen = self._kickstart_gen
            self._kickstart_active = True
            self.pump.value = KICKSTART_DUTY
            timer = threading.Timer(KICKSTART_DURATION_SEC, self._finish_kickstart, args=(gen,))
            timer.daemon = True
            self._kickstart_timer = timer
            timer.start()
        elif not self._kickstart_active:
            self.pump.value = clamped

    def _cancel_valve_kickstart_locked(self) -> None:
        self._valve_kickstart_gen += 1
        self._valve_kickstart_active = False
        if self._valve_kickstart_timer is not None:
            self._valve_kickstart_timer.cancel()
            self._valve_kickstart_timer = None

    def _finish_valve_kickstart(self, gen: int) -> None:
        with self._lock:
            if self._valve_kickstart_gen != gen:
                return
            self._valve_kickstart_active = False
            self._valve_kickstart_timer = None
            if self._emergency_locked or self._valve_target_duty <= 0.0:
                self.valve.value = 0.0
            else:
                self.valve.value = self._valve_target_duty

    def _set_valve_open_locked(self, open_valve: bool) -> None:
        """솔레노이드 밸브 PWM 제어 (4.5V 정격 보호): 개방 시 0.0, 폐쇄 시 0.1초 0.75 흡인 후 0.42 유지."""
        if open_valve or self._emergency_locked:
            self._cancel_valve_kickstart_locked()
            self._valve_target_duty = 0.0
            self.valve.value = VALVE_OPEN_DUTY
            return

        was_open = self._valve_target_duty <= 0.0 and not self._valve_kickstart_active
        self._valve_target_duty = VALVE_CLOSED_DUTY
        if was_open:
            self._cancel_valve_kickstart_locked()
            gen = self._valve_kickstart_gen
            self._valve_kickstart_active = True
            self.valve.value = KICKSTART_DUTY
            timer = threading.Timer(KICKSTART_DURATION_SEC, self._finish_valve_kickstart, args=(gen,))
            timer.daemon = True
            self._valve_kickstart_timer = timer
            timer.start()
        elif not self._valve_kickstart_active:
            self.valve.value = VALVE_CLOSED_DUTY

    def _emit(self, event_type: str, payload: Dict[str, Any]) -> None:
        if self._on_event:
            try:
                self._on_event(event_type, payload)
            except Exception:
                logger.exception("이벤트 콜백 실행 중 오류 (%s)", event_type)

    def _emit_status_locked(self, reason: str, esp32_connected: Optional[bool] = None) -> Dict[str, Any]:
        connected = (
            esp32_connected
            if esp32_connected is not None
            else (bool(self._is_esp32_connected()) if self._is_esp32_connected else False)
        )
        return {
            "esp32_connected": connected,
            "mode": self._mode.value,
            "state": self._state.value,
            "pump_duty": round(float(self.pump.value), 4),
            "pump_target_duty": round(self._pump_target_duty, 4),
            "valve_duty": round(float(self.valve.value), 4),
            "buzzer_active": bool(self.buzzer.value),
            "emergency_stop_locked": self._emergency_locked,
            "estop_button_pressed": False,
            "reason": reason,
        }

    # --- 비상정지 및 인터락 ---

    def trigger_emergency_stop(self, reason: str = "비상정지 작동") -> None:
        """즉시 펌프(GPIO 17) 0.0 차단, 밸브(GPIO 27) 0.42 개방(배기), 부저(GPIO 23) 경고음 및 EMERGENCY_STOP 잠금."""
        with self._lock:
            self._set_pump_duty_locked(0.0)
            self._set_valve_open_locked(True)
            self.buzzer.on()
            self._emergency_locked = True
            self._auto_relief_active = False
            self._mode = SocketMode.MANUAL
            self._manual_command = None
            self._state = SystemState.EMERGENCY_STOP
            self._last_message = reason
            status_payload = self._emit_status_locked("EMERGENCY_STOP")
            logger.critical("EMERGENCY STOP: %s", reason)

        self._emit("SYSTEM_STATUS", status_payload)

    def reset_emergency_stop(self) -> tuple[bool, str]:
        """명시적 리셋 API 호출 시 비상정지 인터락 해제 및 액추에이터 안전 초기화 (IDLE 시 코일 발열 방지를 위해 0.0)."""
        with self._lock:
            self.buzzer.off()
            self._set_pump_duty_locked(0.0)
            self._emergency_locked = False
            self._auto_relief_active = False
            self._overpressure_streak = 0
            self._set_valve_open_locked(True)
            self._manual_command = None
            self._state = SystemState.IDLE
            self._last_message = "비상정지 해제 및 시스템 초기화 완료"
            status_payload = self._emit_status_locked("EMERGENCY_RESET")
            logger.info("비상정지 인터락 해제 완료")

        self._emit("SYSTEM_STATUS", status_payload)
        return True, self._last_message

    # --- 직접 제어 API (펌프 / 밸브 / 자동 목표) ---

    def set_pump_power(self, power: float) -> Dict[str, Any]:
        """POST /api/control/pump: 0.0~1.0 입력을 power * 0.42로 스케일링하여 펌프 PWM 제어."""
        if not (0.0 <= power <= 1.0):
            raise ValueError("power는 0.0 ~ 1.0 범위여야 합니다.")

        with self._lock:
            if self._emergency_locked:
                raise PermissionError("EMERGENCY_STOP 상태입니다. /api/reset 호출 전까지 펌프를 켤 수 없습니다.")

            self._mode = SocketMode.MANUAL
            self._manual_command = None
            self._auto_relief_active = False
            target_duty = round(power * MAX_SAFE_DUTY, 4)

            if target_duty > 0.0:
                self._set_valve_open_locked(False)
                self._set_pump_duty_locked(target_duty)
                self._state = SystemState.INFLATING
                self._last_message = f"펌프 구동 (power={power:.2f}, target_duty={target_duty:.3f})"
            else:
                self._set_pump_duty_locked(0.0)
                self._state = SystemState.DEFLATING if self.valve.value == 0.0 else SystemState.IDLE
                self._last_message = "펌프 정지"

            status_payload = self._emit_status_locked("MANUAL_PUMP_CONTROL")
            result = self.get_status_dict()

        self._emit("SYSTEM_STATUS", status_payload)
        return result

    def set_valve(self, open_valve: bool) -> Dict[str, Any]:
        """POST /api/control/valve: open=True 시 0.0 개방(전원 차단), open=False 시 1.0 폐쇄(전원 공급)."""
        with self._lock:
            if self._emergency_locked:
                raise PermissionError("EMERGENCY_STOP 상태입니다. /api/reset 후 밸브를 제어하세요.")

            self._mode = SocketMode.MANUAL
            self._manual_command = None
            self._auto_relief_active = False

            if open_valve:
                self._set_pump_duty_locked(0.0)
                self._set_valve_open_locked(True)
                self._state = SystemState.DEFLATING
                self._last_message = f"솔레노이드 밸브 개방 (duty={VALVE_OPEN_DUTY})"
            else:
                self._set_valve_open_locked(False)
                self._state = SystemState.INFLATING if self._pump_target_duty > 0.0 else SystemState.IDLE
                self._last_message = f"솔레노이드 밸브 폐쇄 (duty={VALVE_CLOSED_DUTY})"

            status_payload = self._emit_status_locked("MANUAL_VALVE_CONTROL")
            result = self.get_status_dict()

        self._emit("SYSTEM_STATUS", status_payload)
        return result

    def set_auto_target(self, target_fsr: int) -> Dict[str, Any]:
        """POST /api/control/auto: 목표 FSR 압력값으로 폐루프 자동 모드 시작."""
        events_to_emit: list[tuple[str, Dict[str, Any]]] = []
        with self._lock:
            if self._emergency_locked:
                raise PermissionError("EMERGENCY_STOP 상태에서는 AUTO 모드로 전환할 수 없습니다.")

            thresholds = self.store.get_thresholds()
            if target_fsr < 0 or target_fsr > thresholds["max_safe_pressure"]:
                raise ValueError("PRESSURE_LIMIT_EXCEEDED")

            self._target_pressure = int(target_fsr)
            self._mode = SocketMode.AUTO
            self._manual_command = None
            self._auto_relief_active = False
            self._apply_auto_control_locked(
                self._last_avg_pressure,
                thresholds["tolerance"],
                thresholds["sensitivity"],
                events_to_emit,
            )
            self._last_message = f"자동 압력 제어 시작 (target_fsr={target_fsr})"
            status_payload = self._emit_status_locked("AUTO_CONTROL_START")
            result = self.get_status_dict()

        for event_type, payload in events_to_emit:
            self._emit(event_type, payload)
        self._emit("SYSTEM_STATUS", status_payload)
        return result

    # --- 프론트엔드 v1 API 지원 메서드 ---

    def set_mode(self, mode: SocketMode, reason: str = "API_MODE_CHANGE") -> None:
        events_to_emit: list[tuple[str, Dict[str, Any]]] = []
        with self._lock:
            if self._emergency_locked and mode == SocketMode.AUTO:
                raise PermissionError("EMERGENCY_STOP 상태에서는 AUTO 모드로 전환할 수 없습니다.")
            self._mode = mode
            self._manual_command = None
            self._auto_relief_active = False
            if mode == SocketMode.MANUAL and not self._emergency_locked:
                self._set_pump_duty_locked(0.0)
                self._set_valve_open_locked(True)
                self._state = SystemState.IDLE
            elif mode == SocketMode.AUTO and not self._emergency_locked:
                if self._target_pressure is None:
                    self._target_pressure = self._last_avg_pressure if self._last_avg_pressure > 0 else 1500
                thresholds = self.store.get_thresholds()
                self._apply_auto_control_locked(
                    self._last_avg_pressure,
                    thresholds["tolerance"],
                    thresholds["sensitivity"],
                    events_to_emit,
                )
            self._last_message = f"모드 전환: {mode.value}"
            status_payload = self._emit_status_locked(reason)

        for event_type, payload in events_to_emit:
            self._emit(event_type, payload)
        self._emit("SYSTEM_STATUS", status_payload)

    def start_manual_adjust(self, action: AdjustAction, target_pressure: int) -> tuple[int, str]:
        """API-03: 수동 압력/조임 조절 명령 실행."""
        events_to_emit: list[tuple[str, Dict[str, Any]]] = []
        with self._lock:
            if self._emergency_locked:
                raise PermissionError("EMERGENCY_STOP 상태입니다. /api/reset 후 조작하세요.")
            if self._mode == SocketMode.AUTO:
                raise RuntimeError("AUTO_MODE_ACTIVE")

            thresholds = self.store.get_thresholds()
            if target_pressure < 0 or target_pressure > thresholds["max_safe_pressure"]:
                raise ValueError("PRESSURE_LIMIT_EXCEEDED")

            self._command_seq += 1
            cmd_id = self._command_seq
            before_p = self._last_avg_pressure
            self._auto_relief_active = False

            if action == AdjustAction.HOLD:
                self._set_pump_duty_locked(0.0)
                self._set_valve_open_locked(False)
                self._state = SystemState.HOLDING
                self._manual_command = None
                self.store.add_socket_log("MANUAL", "HOLD", before_p, before_p)
                events_to_emit.append(
                    (
                        "SOCKET_ADJUSTED",
                        {
                            "action": "HOLD",
                            "before_pressure": before_p,
                            "after_pressure": before_p,
                            "trigger": "MANUAL",
                        },
                    )
                )
                events_to_emit.append(("SYSTEM_STATUS", self._emit_status_locked("MANUAL_ADJUST_HOLD")))
                result = (cmd_id, "COMPLETED")
            else:
                self._target_pressure = target_pressure
                self._manual_command = {
                    "command_id": cmd_id,
                    "action": action.value,
                    "target_pressure": target_pressure,
                    "before_pressure": before_p,
                }

                if action == AdjustAction.INFLATE:
                    self._set_valve_open_locked(False)
                    self._set_pump_duty_locked(MAX_SAFE_DUTY)
                    self._state = SystemState.INFLATING
                elif action == AdjustAction.DEFLATE:
                    self._set_pump_duty_locked(0.0)
                    self._set_valve_open_locked(True)
                    self._state = SystemState.DEFLATING

                events_to_emit.append(("SYSTEM_STATUS", self._emit_status_locked(f"MANUAL_ADJUST_{action.value}")))
                result = (cmd_id, "EXECUTING")

        for event_type, payload in events_to_emit:
            self._emit(event_type, payload)
        return result

    def mute_buzzer(self) -> None:
        with self._lock:
            self.buzzer.off()

    def process_sensor_readings(self, fsr_list: List[int], tact_switch: Optional[bool] = None) -> None:
        """UART 센서 수신 시마다 과압 보호, 수동 목표 도달 확인, AUTO 폐루프 피팅 실행."""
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
                    self._set_pump_duty_locked(0.0)
                    self._set_valve_open_locked(False)
                    self._state = SystemState.IDLE
                elif self._target_pressure is None:
                    self._target_pressure = avg_pressure or 1500
                events_to_emit.append(("SYSTEM_STATUS", self._emit_status_locked("TACT_SWITCH_PRESSED")))
            if tact_switch is not None:
                self._prev_tact_switch = tact_switch

            thresholds = self.store.get_thresholds()
            over_thresh = thresholds["over_pressure_threshold"]
            tolerance = thresholds["tolerance"]
            sensitivity = thresholds["sensitivity"]

            # 1. 과압 자동 보호 (Auto-Relief) — 연속 OVER_PRESSURE_DEBOUNCE_COUNT회 초과 시에만 작동 (노이즈 스파이크 무시)
            if max_fsr > over_thresh:
                self._overpressure_streak += 1
            else:
                self._overpressure_streak = 0

            if self._overpressure_streak >= OVER_PRESSURE_DEBOUNCE_COUNT:
                was_active = (
                    not self._auto_relief_active
                    or self.pump.value > 0.0
                    or self.valve.value > 0.0
                    or self._mode == SocketMode.AUTO
                )
                self._auto_relief_active = True
                self._set_pump_duty_locked(0.0)
                self._set_valve_open_locked(True)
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
                # 1-b. 과압 자동 보호 감압 완료 복귀 (히스테리시스: over_thresh - tolerance 이하 도달 시 밸브 폐쇄)
                if self._auto_relief_active:
                    safe_clear_level = max(0, over_thresh - tolerance)
                    if max_fsr <= safe_clear_level:
                        self._auto_relief_active = False
                        self.buzzer.off()
                        self._set_pump_duty_locked(0.0)
                        self._set_valve_open_locked(False)
                        self._state = SystemState.IDLE
                        self._last_message = f"과압 해소 완료 (max_fsr={max_fsr} <= {safe_clear_level}) -> 밸브 폐쇄"
                        events_to_emit.append(("SYSTEM_STATUS", self._emit_status_locked("OVER_PRESSURE_CLEARED")))
                        logger.info(self._last_message)
                # 2. 진행 중인 수동 명령 목표 도달 체크
                elif self._manual_command is not None:
                    cmd = self._manual_command
                    target = cmd["target_pressure"]
                    action = cmd["action"]
                    reached = (
                        (action == "INFLATE" and avg_pressure >= target - tolerance)
                        or (action == "DEFLATE" and avg_pressure <= target + tolerance)
                    )
                    if reached:
                        self._set_pump_duty_locked(0.0)
                        self._set_valve_open_locked(False)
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

                # 3. AUTO 모드 폐루프 압력 유지 (최대 듀티 MAX_SAFE_DUTY 클램핑 적용)
                elif self._mode == SocketMode.AUTO and self._target_pressure is not None:
                    self._apply_auto_control_locked(avg_pressure, tolerance, sensitivity, events_to_emit)

        for event_type, payload in events_to_emit:
            self._emit(event_type, payload)

    def _apply_auto_control_locked(
        self,
        avg_pressure: int,
        tolerance: int,
        sensitivity: str,
        events_to_emit: list[tuple[str, Dict[str, Any]]],
    ) -> None:
        """AUTO 모드 폐루프 제어: 반드시 self._lock 내부에서 호출."""
        if self._target_pressure is None or self._emergency_locked:
            return
        low_bound = self._target_pressure - tolerance
        high_bound = self._target_pressure + tolerance
        min_power = SENSITIVITY_MIN_POWER.get(sensitivity, 0.90)

        if avg_pressure < low_bound:
            ratio = (self._target_pressure - avg_pressure) / max(1, self._target_pressure)
            norm_power = min(1.0, max(min_power, ratio))
            self._set_valve_open_locked(False)
            self._set_pump_duty_locked(norm_power * MAX_SAFE_DUTY)
            self._state = SystemState.INFLATING
        elif avg_pressure > high_bound:
            self._set_pump_duty_locked(0.0)
            self._set_valve_open_locked(True)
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
            self._set_pump_duty_locked(0.0)
            self._set_valve_open_locked(False)
            self._state = SystemState.HOLDING

    def set_calibration_target(self, baseline_fsr: List[int]) -> None:
        with self._lock:
            self._target_pressure = int(sum(baseline_fsr) / len(baseline_fsr))

    def get_status_dict(self) -> Dict[str, Any]:
        with self._lock:
            return {
                "state": self._state,
                "mode": self._mode,
                "pump_duty": round(float(self.pump.value), 4),
                "pump_target_duty": round(self._pump_target_duty, 4),
                "pump_power": round(self._pump_target_duty / MAX_SAFE_DUTY, 3) if MAX_SAFE_DUTY > 0 else 0.0,
                "valve_duty": round(float(self.valve.value), 4),
                "valve_open": bool(self.valve.value == 0.0),
                "buzzer_active": bool(self.buzzer.value),
                "emergency_stop_locked": self._emergency_locked,
                "estop_button_pressed": False,
                "target_pressure": self._target_pressure,
                "last_avg_pressure": self._last_avg_pressure,
                "gpio_backend": self.gpio_backend,
                "message": self._last_message,
            }

    def close(self) -> None:
        with self._lock:
            self._set_pump_duty_locked(0.0)
            self._set_valve_open_locked(True)
            self.buzzer.off()
            self.pump.close()
            self.valve.close()
            self.buzzer.close()
