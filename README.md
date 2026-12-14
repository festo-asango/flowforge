# ⚒️ flowforge

**A lightweight async DAG workflow engine for Python: retries, timeouts, result caching,
fan-out and a CLI, in about 800 lines with zero dependencies.**

![CI](https://github.com/festo-asango/flowforge/actions/workflows/ci.yml/badge.svg)
![Python](https://img.shields.io/badge/python-3.10%2B-blue)
![Dependencies](https://img.shields.io/badge/dependencies-zero-brightgreen)
![License](https://img.shields.io/badge/license-MIT-green)

Think a tiny Airflow or Prefect you can read in one sitting. You write plain functions, and
flowforge works out the dependency graph from **parameter names**, then runs everything as
concurrently as the graph allows.

```python
from flowforge import Flow

flow = Flow("etl")

@flow.task(retries=3, retry_delay=0.5, timeout=10)
async def extract(url):                 # `url` comes from run params
    ...

@flow.task(cache=True)
def transform(extract):                 # receives extract's return value
    ...

@flow.task
def load(transform):
    ...

result = flow.run({"url": "https://example.com/data.csv"}, max_concurrency=4)
print(result["load"], result.summary())
```

## Features

| | |
|---|---|
| **Implicit wiring** | A parameter named after a task receives that task's output. No `>>` operators, no XComs. |
| **Async scheduler** | `asyncio`-based, starts each task the moment its inputs are ready. Sync functions run in a thread pool. Global concurrency limit. |
| **Retries** | Per-task count, exponential backoff with a cap, and `retry_on=(ConnectionError, ...)` filters. |
| **Timeouts** | Per-task, enforced with `asyncio.wait_for`; timeouts count as retryable. |
| **Caching** | Content-addressed on disk: the key hashes the task's **source code** and **inputs**, so editing a task invalidates it automatically. |
| **Fan-out** | `map_over="items"` runs a task once per element, concurrently, and collects the results. |
| **Failure semantics** | A failed task skips only its descendants; independent branches finish. `fail_fast=True` cancels everything in flight. |
| **Partial runs** | `targets=["report"]` runs only that task and its ancestors. |
| **Validation** | Cycle detection that names the cycle (`a -> b -> c -> a`), missing-input detection, duplicate names. All checked before anything runs. |
| **Observability** | `Listener` hooks, a coloured console reporter, run summaries, Mermaid export coloured by task status. |
| **CLI** | `flowforge run / graph / list`, with `-p key=value` params (JSON-parsed). |

## Demo

`examples/etl_pipeline.py` fans out over 5 weather stations, survives a flaky upstream with a
retry, then computes stats and anomalies in parallel:

```
$ flowforge run examples/etl_pipeline.py:flow -p days=7 -j 4
[  0.000s] flow 'weather-etl': 6 tasks
[  0.001s]   ▶ fetch
[  0.149s]   ↻ fetch failed (ConnectionError('kisumu: upstream timeout')); retrying in 0.05s
[  0.349s]   ✔ fetch success
[  0.350s]   ▶ anomalies
[  0.350s]   ▶ stats
...
task                     status     attempts      time
------------------------------------------------------
stations                 success           1     0.9ms
fetch                    success           6   348.2ms
clean                    success           1     0.5ms
anomalies                success           1     1.8ms
stats                    success           1     3.1ms
report                   success           1     0.2ms
------------------------------------------------------
OK in 353.4ms
```

Run it again and `stats` is served from the cache (`⚡ stats cached`).

```mermaid
flowchart LR
    stations --> fetch --> clean
    clean --> stats & anomalies
    stats & anomalies --> report
```

## How the scheduler works

1. **Validate.** Build `task -> deps` from signatures and `after=[...]`, run a three-colour DFS
   for cycles, and check every parameter resolves to a task, a param or a default.
2. **Seed.** Every task with no unmet dependencies goes into a ready queue.
3. **Loop.** Start ready tasks up to `max_concurrency`, then `asyncio.wait(FIRST_COMPLETED)`.
   On success, decrement each child's unmet-dependency set and queue any that reach zero.
   On failure, mark every descendant `SKIPPED` (and with `fail_fast`, cancel what is running).
4. **Report.** Every task ends as `success`, `cached`, `failed`, `skipped` or `cancelled`, with
   attempt counts and timings.

## Testing

```bash
pip install -e ".[dev]"
pytest
```

19 tests cover data passing, real concurrency (timing-based), concurrency limits, retry and
backoff, exception filters, timeouts, fail-fast cancellation, cache hits and invalidation,
fan-out, partial runs, cycle reporting and listener hooks.

## Limitations

- Timeouts on **sync** tasks stop the scheduler waiting, but Python can't kill the worker
  thread. Prefer `async def` for work that must be interruptible.
- Single process. A distributed executor backed by Redis is on the roadmap.

## License

MIT
