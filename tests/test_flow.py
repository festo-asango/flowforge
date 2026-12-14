import asyncio
import threading
import time

import pytest

from flowforge import (
    CycleError,
    Flow,
    FlowDefinitionError,
    FlowFailed,
    Listener,
    Status,
)
from flowforge.graph import find_cycle, topological_levels


def run(flow, *args, **kw):
    kw.setdefault("cache_dir", None)
    return flow.run(*args, **kw)


def test_data_flows_through_parameter_names():
    f = Flow("etl")

    @f.task
    def extract():
        return [3, 1, 2]

    @f.task
    def transform(extract, factor):
        return sorted(x * factor for x in extract)

    @f.task
    async def load(transform):
        await asyncio.sleep(0)
        return sum(transform)

    r = run(f, {"factor": 10})
    assert r.ok
    assert r["transform"] == [10, 20, 30]
    assert r["load"] == 60


def test_independent_tasks_run_concurrently():
    f = Flow("parallel")
    for i in range(5):

        async def sleeper(i=i):
            await asyncio.sleep(0.2)
            return i

        f.add(sleeper, name=f"s{i}")
    t0 = time.perf_counter()
    r = run(f, max_concurrency=5)
    assert r.ok and time.perf_counter() - t0 < 0.6  # not 1.0s serial


def test_concurrency_limit_is_respected():
    f = Flow("limited")
    active, peak = 0, 0
    lock = threading.Lock()

    def work():
        nonlocal active, peak
        with lock:
            active += 1
            peak = max(peak, active)
        time.sleep(0.05)
        with lock:
            active -= 1

    for i in range(8):
        f.add(work, name=f"w{i}")
    assert run(f, max_concurrency=3).ok
    assert peak <= 3


def test_retries_with_backoff_then_success():
    f = Flow("flaky")
    calls = {"n": 0}

    @f.task(retries=3, retry_delay=0.01)
    def flaky():
        calls["n"] += 1
        if calls["n"] < 3:
            raise ConnectionError("try again")
        return "ok"

    r = run(f)
    assert r["flaky"] == "ok"
    assert r.tasks["flaky"].attempts == 3


def test_retry_on_filters_exceptions():
    f = Flow("strict")

    @f.task(retries=5, retry_on=(ConnectionError,))
    def bad():
        raise ValueError("not retryable")

    r = run(f)
    assert r.tasks["bad"].status == Status.FAILED
    assert r.tasks["bad"].attempts == 1


def test_failure_skips_downstream_but_not_siblings():
    f = Flow("partial")

    @f.task
    def boom():
        raise RuntimeError("x")

    @f.task
    def after_boom(boom):
        return 1

    @f.task
    def grandchild(after_boom):
        return 2

    @f.task
    def independent():
        return 3

    r = run(f)
    assert not r.ok
    assert r.tasks["boom"].status == Status.FAILED
    assert r.tasks["after_boom"].status == Status.SKIPPED
    assert r.tasks["grandchild"].status == Status.SKIPPED
    assert r["independent"] == 3
    with pytest.raises(FlowFailed):
        r.raise_for_failure()


def test_fail_fast_cancels_running_tasks():
    f = Flow("ff")

    @f.task
    async def slow():
        await asyncio.sleep(5)

    @f.task
    async def fast_fail():
        await asyncio.sleep(0.01)
        raise RuntimeError("boom")

    t0 = time.perf_counter()
    r = run(f, fail_fast=True)
    assert time.perf_counter() - t0 < 2
    assert r.tasks["slow"].status == Status.CANCELLED


def test_timeout_fails_task():
    f = Flow("timeout")

    @f.task(timeout=0.05)
    async def hang():
        await asyncio.sleep(10)

    r = run(f)
    assert r.tasks["hang"].status == Status.FAILED
    assert isinstance(r.tasks["hang"].error, (asyncio.TimeoutError, TimeoutError))


def test_cache_skips_recomputation(tmp_path):
    f = Flow("cached")
    calls = {"n": 0}

    @f.task(cache=True)
    def expensive(x):
        calls["n"] += 1
        return x * 2

    r1 = f.run({"x": 21}, cache_dir=str(tmp_path))
    r2 = f.run({"x": 21}, cache_dir=str(tmp_path))
    r3 = f.run({"x": 5}, cache_dir=str(tmp_path))
    assert (r1["expensive"], r2["expensive"], r3["expensive"]) == (42, 42, 10)
    assert r2.tasks["expensive"].status == Status.CACHED
    assert calls["n"] == 2


def test_map_over_fans_out():
    f = Flow("fanout")

    @f.task
    def urls():
        return ["a", "bb", "ccc"]

    @f.task(map_over="urls")
    async def fetch(urls):
        await asyncio.sleep(0.01)
        return len(urls)

    assert run(f)["fetch"] == [1, 2, 3]


def test_targets_run_only_needed_subgraph():
    f = Flow("targets")
    ran = []

    @f.task
    def a():
        ran.append("a")

    @f.task
    def b(a):
        ran.append("b")

    @f.task
    def c():
        ran.append("c")

    r = run(f, targets=["b"])
    assert sorted(ran) == ["a", "b"] and set(r.tasks) == {"a", "b"}


def test_after_adds_ordering_only_dependency():
    f = Flow("after")
    order = []

    @f.task
    def setup():
        order.append("setup")

    @f.task(after=["setup"])
    def work():
        order.append("work")

    run(f, max_concurrency=4)
    assert order == ["setup", "work"]


def test_validation_errors():
    f = Flow("bad")

    @f.task
    def needs(missing_param):
        return 1

    with pytest.raises(FlowDefinitionError, match="missing_param"):
        f.validate()
    with pytest.raises(FlowDefinitionError, match="duplicate"):
        f.add(needs, name="needs")


def test_cycle_detection():
    f = Flow("cyclic")

    @f.task
    def a(c):
        return 1

    @f.task
    def b(a):
        return 1

    @f.task
    def c(b):
        return 1

    with pytest.raises(CycleError) as exc:
        f.validate()
    assert exc.value.cycle[0] == exc.value.cycle[-1]
    assert set(exc.value.cycle) == {"a", "b", "c"}


def test_graph_levels():
    deps = {"a": [], "b": ["a"], "c": ["a"], "d": ["b", "c"]}
    assert topological_levels(deps) == [["a"], ["b", "c"], ["d"]]
    assert find_cycle(deps) is None


def test_listener_hooks_fire():
    events = []

    class Recorder(Listener):
        def on_task_start(self, r):
            events.append(("start", r.name))

        def on_task_end(self, r):
            events.append(("end", r.name, r.status.value))

    f = Flow("hooks")
    f.add(lambda: 1, name="one")
    run(f, listeners=[Recorder()])
    assert events == [("start", "one"), ("end", "one", "success")]


def test_mermaid_export_includes_status():
    f = Flow("viz")

    @f.task
    def a():
        return 1

    @f.task
    def b(a):
        return 2

    m = f.to_mermaid(run(f))
    assert "a --> b" in m and "style b fill:#d3f9d8" in m


def test_run_inside_event_loop_raises():
    f = Flow("loop")
    f.add(lambda: 1, name="x")

    async def inner():
        with pytest.raises(RuntimeError, match="arun"):
            f.run()
        return (await f.arun(cache_dir=None))["x"]

    assert asyncio.run(inner()) == 1
