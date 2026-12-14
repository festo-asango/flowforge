"""The :class:`Flow` container and its asynchronous scheduler."""

from __future__ import annotations

import asyncio
import functools
import time
from collections.abc import Callable, Iterable, Sequence
from typing import Any, overload

from . import graph
from .cache import ResultCache
from .events import Listener
from .result import RunResult, Status, TaskResult
from .task import RetryPolicy, Task


class FlowDefinitionError(ValueError):
    pass


class Flow:
    """A named collection of tasks wired together by their parameter names.

    >>> flow = Flow("demo")
    >>> @flow.task
    ... def numbers():
    ...     return [1, 2, 3]
    >>> @flow.task
    ... def total(numbers):
    ...     return sum(numbers)
    >>> flow.run()["total"]
    6
    """

    def __init__(self, name: str, description: str = "") -> None:
        self.name = name
        self.description = description
        self.tasks: dict[str, Task] = {}

    # ----------------------------------------------------------- definition
    @overload
    def task(self, fn: Callable[..., Any]) -> Task: ...
    @overload
    def task(self, fn: None = None, **options: Any) -> Callable[[Callable[..., Any]], Task]: ...

    def task(self, fn: Callable[..., Any] | None = None, **options: Any):
        """Register a task. Usable as ``@flow.task`` or ``@flow.task(retries=3, ...)``.

        Options: ``name``, ``retries``, ``retry_delay``, ``backoff``, ``retry_on``,
        ``timeout``, ``cache``, ``after`` (ordering-only deps), ``tags``, ``map_over``.
        """

        def register(f: Callable[..., Any]) -> Task:
            return self.add(f, **options)

        return register(fn) if fn is not None else register

    def add(
        self,
        fn: Callable[..., Any],
        *,
        name: str | None = None,
        retries: int = 0,
        retry_delay: float = 0.0,
        backoff: float = 2.0,
        retry_on: tuple[type[BaseException], ...] = (Exception,),
        timeout: float | None = None,
        cache: bool = False,
        after: Sequence[str] = (),
        tags: Iterable[str] = (),
        map_over: str | None = None,
    ) -> Task:
        task_name = name or fn.__name__
        if task_name in self.tasks:
            raise FlowDefinitionError(f"duplicate task name {task_name!r}")
        t = Task(
            name=task_name,
            fn=fn,
            retry=RetryPolicy(
                retries=retries, delay=retry_delay, backoff=backoff, retry_on=retry_on
            ),
            timeout=timeout,
            cache=cache,
            after=tuple(after),
            tags=frozenset(tags),
        )
        if map_over is not None and map_over not in t.param_names:
            raise FlowDefinitionError(f"{task_name}: map_over={map_over!r} is not a parameter")
        t.map_over = map_over  # type: ignore[attr-defined]
        self.tasks[task_name] = t
        return t

    # ------------------------------------------------------------ inspection
    def dependencies(self) -> dict[str, list[str]]:
        names = set(self.tasks)
        deps = {n: t.all_deps(names) for n, t in self.tasks.items()}
        for n, t in self.tasks.items():
            unknown = [a for a in t.after if a not in names]
            if unknown:
                raise FlowDefinitionError(f"{n}: unknown 'after' tasks {unknown}")
        return deps

    def validate(self, params: dict[str, Any] | None = None) -> list[list[str]]:
        """Check the flow is runnable. Returns the parallel execution levels."""
        params = params or {}
        deps = self.dependencies()
        levels = graph.topological_levels(deps)  # raises CycleError
        names = set(self.tasks)
        for t in self.tasks.values():
            for p in t.signature.parameters.values():
                if p.kind not in (p.POSITIONAL_OR_KEYWORD, p.KEYWORD_ONLY):
                    continue
                if p.name in names or p.name in params or p.default is not p.empty:
                    continue
                raise FlowDefinitionError(
                    f"task {t.name!r} needs {p.name!r}, which is neither a task nor a param"
                )
        return levels

    def to_mermaid(self, result: RunResult | None = None) -> str:
        status = {n: r.status.value for n, r in result.tasks.items()} if result else None
        return graph.to_mermaid(self.dependencies(), status)

    def __repr__(self) -> str:
        return f"Flow({self.name!r}, tasks={list(self.tasks)})"

    # -------------------------------------------------------------- running
    def run(self, params: dict[str, Any] | None = None, **kwargs: Any) -> RunResult:
        """Synchronous wrapper around :meth:`arun`."""
        try:
            asyncio.get_running_loop()
        except RuntimeError:
            return asyncio.run(self.arun(params, **kwargs))
        raise RuntimeError("Flow.run() called inside an event loop; use `await flow.arun()`")

    async def arun(
        self,
        params: dict[str, Any] | None = None,
        *,
        targets: Sequence[str] | None = None,
        max_concurrency: int = 8,
        fail_fast: bool = False,
        cache_dir: str | None = ".flowforge-cache",
        listeners: Sequence[Listener] = (),
    ) -> RunResult:
        params = dict(params or {})
        self.validate(params)
        deps = self.dependencies()
        if targets:
            missing = [t for t in targets if t not in self.tasks]
            if missing:
                raise FlowDefinitionError(f"unknown targets {missing}")
            selected = graph.ancestors(deps, targets)
        else:
            selected = set(self.tasks)
        return await _Executor(
            self, params, selected, deps, max_concurrency, fail_fast, cache_dir, list(listeners)
        ).execute()


class _Executor:
    def __init__(
        self,
        flow: Flow,
        params: dict[str, Any],
        selected: set[str],
        deps: dict[str, list[str]],
        max_concurrency: int,
        fail_fast: bool,
        cache_dir: str | None,
        listeners: list[Listener],
    ) -> None:
        self.flow = flow
        self.params = params
        self.selected = selected
        self.deps = {n: [d for d in deps[n] if d in selected] for n in selected}
        self.limit = max(1, max_concurrency)
        self.fail_fast = fail_fast
        self.cache = ResultCache(cache_dir) if cache_dir else None
        self.listeners = listeners
        self.results = {n: TaskResult(n) for n in sorted(selected)}
        self.run = RunResult(flow.name, self.results)

    def _emit(self, hook: str, *args: Any) -> None:
        for listener in self.listeners:
            getattr(listener, hook)(*args)

    async def execute(self) -> RunResult:
        self.run.started = time.perf_counter()
        self._emit("on_flow_start", self.flow.name, sorted(self.selected))
        waiting = {n: set(ds) for n, ds in self.deps.items()}
        children: dict[str, list[str]] = {n: [] for n in self.selected}
        for n, ds in self.deps.items():
            for d in ds:
                children[d].append(n)

        ready = sorted(n for n, ds in waiting.items() if not ds)
        running: dict[asyncio.Task[None], str] = {}
        aborted = False

        while ready or running:
            while ready and len(running) < self.limit and not aborted:
                name = ready.pop(0)
                running[asyncio.create_task(self._run_task(name))] = name
            if not running:
                break
            done, _ = await asyncio.wait(running, return_when=asyncio.FIRST_COMPLETED)
            for fut in done:
                name = running.pop(fut)
                res = self.results[name]
                if res.status.ok:
                    for c in children[name]:
                        waiting[c].discard(name)
                        if not waiting[c] and self.results[c].status == Status.PENDING:
                            ready.append(c)
                    ready.sort()
                else:
                    for d in sorted(graph.descendants(self.deps, name)):
                        if self.results[d].status == Status.PENDING:
                            self.results[d].status = Status.SKIPPED
                            self._emit("on_task_end", self.results[d])
                    if self.fail_fast and not aborted:
                        aborted = True
                        for other in running:
                            other.cancel()
            if aborted and running:
                await asyncio.gather(*running, return_exceptions=True)
                running.clear()

        for r in self.results.values():
            if r.status == Status.PENDING:
                r.status = Status.SKIPPED if not aborted else Status.CANCELLED
        self.run.finished = time.perf_counter()
        self._emit("on_flow_end", self.run)
        return self.run

    def _inputs(self, task: Task) -> dict[str, Any]:
        kwargs: dict[str, Any] = {}
        for p in task.param_names:
            if p in self.flow.tasks and p in self.results:
                kwargs[p] = self.results[p].value
            elif p in self.params:
                kwargs[p] = self.params[p]
        return kwargs

    async def _call(self, task: Task, kwargs: dict[str, Any]) -> Any:
        if task.is_async:
            coro = task.fn(**kwargs)
        else:
            coro = asyncio.to_thread(functools.partial(task.fn, **kwargs))
        if task.timeout is not None:
            return await asyncio.wait_for(coro, task.timeout)
        return await coro

    async def _call_with_retries(self, task: Task, kwargs: dict[str, Any], res: TaskResult) -> Any:
        attempt = 0
        while True:
            attempt += 1
            res.attempts += 1
            try:
                return await self._call(task, kwargs)
            except asyncio.CancelledError:
                raise
            except BaseException as exc:
                retryable = isinstance(exc, task.retry.retry_on) or isinstance(
                    exc, asyncio.TimeoutError
                )
                if not retryable or attempt > task.retry.retries:
                    raise
                delay = task.retry.delay_for(attempt)
                self._emit("on_task_retry", res, exc, delay)
                await asyncio.sleep(delay)

    async def _run_task(self, name: str) -> None:
        task = self.flow.tasks[name]
        res = self.results[name]
        res.status = Status.RUNNING
        res.started = time.perf_counter()
        self._emit("on_task_start", res)
        kwargs = self._inputs(task)
        try:
            key = None
            if task.cache and self.cache is not None:
                key = self.cache.key(task, kwargs)
                hit = self.cache.get(key)
                if hit is not ResultCache.MISS:
                    res.value, res.status = hit, Status.CACHED
                    return
            map_over = getattr(task, "map_over", None)
            if map_over:
                items = list(kwargs[map_over])
                sem = asyncio.Semaphore(self.limit)

                async def one(item: Any) -> Any:
                    async with sem:
                        return await self._call_with_retries(task, {**kwargs, map_over: item}, res)

                res.value = list(await asyncio.gather(*(one(i) for i in items)))
            else:
                res.value = await self._call_with_retries(task, kwargs, res)
            res.status = Status.SUCCESS
            if key is not None:
                self.cache.put(key, res.value)  # type: ignore[union-attr]
        except asyncio.CancelledError:
            res.status = Status.CANCELLED
        except BaseException as exc:  # noqa: BLE001 - we report every failure
            res.status, res.error = Status.FAILED, exc
        finally:
            res.finished = time.perf_counter()
            self._emit("on_task_end", res)
