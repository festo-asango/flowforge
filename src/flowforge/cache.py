"""Content-addressed on-disk cache for task results.

The cache key hashes the task's name, its source code and its pickled inputs,
so editing a task's body or feeding it different data invalidates the entry.
"""

from __future__ import annotations

import hashlib
import inspect
import os
import pickle
from pathlib import Path
from typing import Any

from .task import Task

_MISS = object()


class ResultCache:
    MISS = _MISS

    def __init__(self, directory: str | os.PathLike[str] = ".flowforge-cache") -> None:
        self.dir = Path(directory)

    @staticmethod
    def _source(task: Task) -> str:
        try:
            return inspect.getsource(task.fn)
        except (OSError, TypeError):
            return task.fn.__qualname__

    def key(self, task: Task, inputs: dict[str, Any]) -> str:
        h = hashlib.sha256()
        h.update(task.name.encode())
        h.update(self._source(task).encode())
        for name in sorted(inputs):
            h.update(name.encode())
            try:
                h.update(pickle.dumps(inputs[name], protocol=4))
            except Exception:  # unpicklable input: fall back to repr
                h.update(repr(inputs[name]).encode())
        return h.hexdigest()

    def get(self, key: str) -> Any:
        path = self.dir / key[:2] / key
        if not path.exists():
            return _MISS
        try:
            return pickle.loads(path.read_bytes())
        except Exception:
            return _MISS  # corrupt entry: treat as a miss

    def put(self, key: str, value: Any) -> None:
        path = self.dir / key[:2] / key
        path.parent.mkdir(parents=True, exist_ok=True)
        tmp = path.with_suffix(".tmp")
        tmp.write_bytes(pickle.dumps(value, protocol=4))
        os.replace(tmp, path)

    def clear(self) -> int:
        n = 0
        if self.dir.exists():
            for f in self.dir.rglob("*"):
                if f.is_file():
                    f.unlink()
                    n += 1
        return n
