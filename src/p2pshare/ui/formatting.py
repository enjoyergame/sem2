"""Человекочитаемый прогресс: размер, скорость и оставшееся время."""

from __future__ import annotations

from collections import deque
from collections.abc import Callable
from time import monotonic

_UNITS = ("Б", "КБ", "МБ", "ГБ", "ТБ")


def format_size(nbytes: float) -> str:
    value = float(nbytes)
    for unit in _UNITS[:-1]:
        if abs(value) < 1024:
            return f"{value:.0f} {unit}" if unit == "Б" else f"{value:.1f} {unit}"
        value /= 1024
    return f"{value:.1f} {_UNITS[-1]}"


def format_duration(seconds: float) -> str:
    total = max(0, round(seconds))
    hours, rest = divmod(total, 3600)
    minutes, secs = divmod(rest, 60)
    if hours:
        return f"{hours} ч {minutes} мин"
    if minutes:
        return f"{minutes} мин {secs} с"
    return f"{secs} с"


class ProgressTracker:
    """Считает скорость по скользящему окну и собирает строку состояния."""

    def __init__(self, window: float = 3.0, clock: Callable[[], float] = monotonic) -> None:
        self._window = window
        self._clock = clock
        self._samples: deque[tuple[float, int]] = deque()

    def update(self, done: int, total: int) -> str:
        now = self._clock()
        self._samples.append((now, done))
        while len(self._samples) > 1 and self._samples[0][0] < now - self._window:
            self._samples.popleft()

        first_time, first_done = self._samples[0]
        speed = (done - first_done) / (now - first_time) if now > first_time else 0.0
        percent = 100 * done / total if total else 100.0

        parts = [f"{percent:5.1f}%", f"{format_size(done)} / {format_size(total)}"]
        if speed > 0:
            parts.append(f"{format_size(speed)}/с")
            if total > done:
                parts.append(f"осталось {format_duration((total - done) / speed)}")
        return "  ·  ".join(parts)