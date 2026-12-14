"""Task definitions.

A task is a plain function (sync or ``async``). Its dependencies are inferred
from its parameter names: a parameter called ``extract`` receives the return
value of the task named ``extract``. Parameters that do not name a task are
filled from the run's ``params``, or from the parameter's default value.
"""

from __future__ import annotations

import asyncio
import inspect
from collections.abc import Callable
from dataclasses import dataclass, field
from typing import Any


@dataclass(frozen=True)
class RetryPolicy:
    retries: int = 0
    delay: float = 0.0
    backoff: float = 2.0
    max_delay: float = 60.0
    retry_on: tuple[type[BaseException], ...] = (Exception,)

    def delay_for(self, attempt: int) -> float:
        """Delay before retry number ``attempt`` (1-based)."""
        return min(self.max_delay, self.delay * self.backoff ** (attempt - 1))


@dataclass
class Task:
    name: str
    fn: Callable[..., Any]
    retry: RetryPolicy = field(default_factory=RetryPolicy)
    timeout: float | None = None
    cache: bool = False
    after: tuple[str, ...] = ()
    tags: frozenset[str] = frozenset()
    description: str = ""

    def __post_init__(self) -> None:
        self.signature = inspect.signature(self.fn)
        self.is_async = asyncio.iscoroutinefunction(self.fn)
        if not self.description and self.fn.__doc__:
            self.description = inspect.cleandoc(self.fn.__doc__).splitlines()[0]

    @property
    def param_names(self) -> list[str]:
        return [
            p.name
            for p in self.signature.parameters.values()
            if p.kind in (p.POSITIONAL_OR_KEYWORD, p.KEYWORD_ONLY)
        ]

    def data_deps(self, task_names: set[str]) -> list[str]:
        return [p for p in self.param_names if p in task_names]

    def all_deps(self, task_names: set[str]) -> list[str]:
        deps = self.data_deps(task_names)
        return deps + [a for a in self.after if a not in deps]

    def __call__(self, *args: Any, **kwargs: Any) -> Any:
        """Tasks stay directly callable, which keeps them easy to unit test."""
        return self.fn(*args, **kwargs)
