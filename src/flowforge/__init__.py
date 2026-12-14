"""flowforge: a lightweight async DAG workflow engine.

Define tasks as plain functions; dependencies come from parameter names.
"""

from .cache import ResultCache
from .events import ConsoleReporter, Listener
from .flow import Flow, FlowDefinitionError
from .graph import CycleError
from .result import FlowFailed, RunResult, Status, TaskResult
from .task import RetryPolicy, Task

__all__ = [
    "ConsoleReporter",
    "CycleError",
    "Flow",
    "FlowDefinitionError",
    "FlowFailed",
    "Listener",
    "ResultCache",
    "RetryPolicy",
    "RunResult",
    "Status",
    "Task",
    "TaskResult",
]
__version__ = "0.1.0"
