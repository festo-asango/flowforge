"""Run results."""

from __future__ import annotations

import enum
from dataclasses import dataclass, field
from typing import Any


class Status(str, enum.Enum):
    PENDING = "pending"
    RUNNING = "running"
    SUCCESS = "success"
    CACHED = "cached"
    FAILED = "failed"
    SKIPPED = "skipped"
    CANCELLED = "cancelled"

    @property
    def ok(self) -> bool:
        return self in (Status.SUCCESS, Status.CACHED)


@dataclass
class TaskResult:
    name: str
    status: Status = Status.PENDING
    value: Any = None
    error: BaseException | None = None
    attempts: int = 0
    started: float | None = None
    finished: float | None = None

    @property
    def duration(self) -> float:
        if self.started is None or self.finished is None:
            return 0.0
        return self.finished - self.started


class FlowFailed(RuntimeError):
    def __init__(self, result: RunResult) -> None:
        self.result = result
        failed = ", ".join(r.name for r in result.failed)
        super().__init__(f"flow {result.flow!r} failed: {failed}")


@dataclass
class RunResult:
    flow: str
    tasks: dict[str, TaskResult] = field(default_factory=dict)
    started: float = 0.0
    finished: float = 0.0

    @property
    def ok(self) -> bool:
        return all(r.status.ok for r in self.tasks.values())

    @property
    def failed(self) -> list[TaskResult]:
        return [r for r in self.tasks.values() if r.status == Status.FAILED]

    @property
    def duration(self) -> float:
        return self.finished - self.started

    def __getitem__(self, name: str) -> Any:
        r = self.tasks[name]
        if not r.status.ok:
            raise KeyError(f"task {name!r} has no value (status: {r.status.value})")
        return r.value

    def raise_for_failure(self) -> RunResult:
        if not self.ok:
            raise FlowFailed(self)
        return self

    def summary(self) -> str:
        rows = [f"{'task':<24} {'status':<10} {'attempts':>8} {'time':>9}"]
        rows.append("-" * len(rows[0]))
        for r in sorted(self.tasks.values(), key=lambda r: (r.started or float("inf"), r.name)):
            rows.append(
                f"{r.name:<24} {r.status.value:<10} {r.attempts:>8} {r.duration * 1000:>7.1f}ms"
            )
        rows.append("-" * len(rows[0]))
        state = "OK" if self.ok else "FAILED"
        rows.append(f"{state} in {self.duration * 1000:.1f}ms")
        return "\n".join(rows)
