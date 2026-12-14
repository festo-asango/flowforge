"""Lifecycle hooks for observing a run (logging, metrics, progress bars)."""

from __future__ import annotations

import sys
import time
from typing import TextIO

from .result import RunResult, TaskResult


class Listener:
    """Subclass and override the hooks you care about."""

    def on_flow_start(self, flow: str, tasks: list[str]) -> None: ...
    def on_task_start(self, result: TaskResult) -> None: ...
    def on_task_retry(self, result: TaskResult, error: BaseException, delay: float) -> None: ...
    def on_task_end(self, result: TaskResult) -> None: ...
    def on_flow_end(self, result: RunResult) -> None: ...


class ConsoleReporter(Listener):
    COLORS = {
        "success": "\033[32m",
        "cached": "\033[36m",
        "failed": "\033[31m",
        "skipped": "\033[90m",
        "cancelled": "\033[33m",
    }
    RESET = "\033[0m"

    def __init__(self, stream: TextIO | None = None, color: bool | None = None) -> None:
        self.stream = stream or sys.stderr
        self.color = self.stream.isatty() if color is None else color
        self._t0 = time.perf_counter()

    def _c(self, text: str, status: str) -> str:
        return f"{self.COLORS.get(status, '')}{text}{self.RESET}" if self.color else text

    def _log(self, msg: str) -> None:
        print(f"[{time.perf_counter() - self._t0:7.3f}s] {msg}", file=self.stream)

    def on_flow_start(self, flow: str, tasks: list[str]) -> None:
        self._t0 = time.perf_counter()
        self._log(f"flow {flow!r}: {len(tasks)} tasks")

    def on_task_start(self, result: TaskResult) -> None:
        self._log(f"  ▶ {result.name}")

    def on_task_retry(self, result: TaskResult, error: BaseException, delay: float) -> None:
        self._log(f"  ↻ {result.name} failed ({error!r}); retrying in {delay:.2f}s")

    def on_task_end(self, result: TaskResult) -> None:
        s = result.status.value
        icon = {"success": "✔", "cached": "⚡", "failed": "✘"}.get(s, "•")
        detail = f" ({result.error!r})" if result.error else ""
        self._log(self._c(f"  {icon} {result.name} {s}{detail}", s))

    def on_flow_end(self, result: RunResult) -> None:
        print("\n" + result.summary(), file=self.stream)
