"""Правило обнаружения перегрузки и конечный автомат.
Модуль не выполняет ввода-вывода и покрывается модульными тестами."""
from dataclasses import dataclass

CONFIRM_WINDOWS = 3
RECOVER_WINDOWS = 6
SLOWDOWN_THRESHOLD = 1.5
INTENSITY_THRESHOLD = 2.0
BACKLOG_THRESHOLD = 0.8


@dataclass(frozen=True)
class Baseline:
    msg_rate: float
    call_duration_ms: float
    pending_capacity: int = 64


@dataclass(frozen=True)
class Features:
    msg_rate: float
    call_duration_ms: float
    pending_sends: int


def conditions(features, baseline):
    slowdown = features.call_duration_ms / max(baseline.call_duration_ms, 1e-9)
    intensity = features.msg_rate / max(baseline.msg_rate, 1e-9)
    backlog = features.pending_sends / max(baseline.pending_capacity, 1)
    return {
        "slowdown": slowdown >= SLOWDOWN_THRESHOLD,
        "intensity": intensity >= INTENSITY_THRESHOLD,
        "backlog": backlog >= BACKLOG_THRESHOLD,
    }


class StateMachine:
    def __init__(self):
        self.state = "NORMAL"
        self._confirm = 0
        self._recover = 0

    def step(self, hits):
        if hits >= 2:
            self._confirm += 1
            self._recover = 0
            if self._confirm >= CONFIRM_WINDOWS:
                self.state = "CRITICAL" if hits == 3 else "WARNING"
                self._confirm = 0
        else:
            self._confirm = 0
            if self.state != "NORMAL":
                self._recover += 1
                if self._recover >= RECOVER_WINDOWS:
                    self.state = "NORMAL"
                    self._recover = 0
        return self.state
