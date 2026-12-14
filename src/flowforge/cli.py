"""Command-line interface.

flowforge run   examples/etl_pipeline.py:flow --param city=Nairobi -j 4
flowforge graph examples/etl_pipeline.py:flow
flowforge list  examples/etl_pipeline.py:flow
"""

from __future__ import annotations

import argparse
import importlib
import importlib.util
import json
import sys
from pathlib import Path

from .events import ConsoleReporter
from .flow import Flow


def load_flow(ref: str) -> Flow:
    """Load ``path/to/file.py:attr`` or ``package.module:attr``."""
    target, _, attr = ref.partition(":")
    attr = attr or "flow"
    if target.endswith(".py") or Path(target).exists():
        path = Path(target).resolve()
        spec = importlib.util.spec_from_file_location(path.stem, path)
        if spec is None or spec.loader is None:
            raise SystemExit(f"cannot import {path}")
        module = importlib.util.module_from_spec(spec)
        sys.modules[path.stem] = module
        spec.loader.exec_module(module)
    else:
        module = importlib.import_module(target)
    obj = getattr(module, attr, None)
    if not isinstance(obj, Flow):
        raise SystemExit(f"{ref}: {attr!r} is not a flowforge.Flow")
    return obj


def _parse_params(pairs: list[str]) -> dict[str, object]:
    params: dict[str, object] = {}
    for pair in pairs:
        key, sep, raw = pair.partition("=")
        if not sep:
            raise SystemExit(f"--param expects key=value, got {pair!r}")
        try:
            params[key] = json.loads(raw)
        except json.JSONDecodeError:
            params[key] = raw
    return params


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(prog="flowforge", description="async DAG workflow engine")
    sub = ap.add_subparsers(dest="cmd", required=True)

    run = sub.add_parser("run", help="execute a flow")
    run.add_argument("flow")
    run.add_argument("-p", "--param", action="append", default=[], help="key=value (JSON ok)")
    run.add_argument("-j", "--jobs", type=int, default=8, help="max concurrent tasks")
    run.add_argument("-t", "--target", action="append", help="run only these tasks + deps")
    run.add_argument("--fail-fast", action="store_true")
    run.add_argument("--no-cache", action="store_true")
    run.add_argument("--mermaid", action="store_true", help="print the coloured graph after")

    graph = sub.add_parser("graph", help="print the DAG as a Mermaid diagram")
    graph.add_argument("flow")

    ls = sub.add_parser("list", help="list tasks in execution order")
    ls.add_argument("flow")

    ns = ap.parse_args(argv)
    flow = load_flow(ns.flow)

    if ns.cmd == "graph":
        print(flow.to_mermaid())
        return 0
    if ns.cmd == "list":
        deps = flow.dependencies()
        for i, level in enumerate(flow.validate(), 1):
            for name in level:
                t = flow.tasks[name]
                after = f"  <- {', '.join(deps[name])}" if deps[name] else ""
                print(f"[{i}] {name}{after}" + (f"   # {t.description}" if t.description else ""))
        return 0

    result = flow.run(
        _parse_params(ns.param),
        targets=ns.target,
        max_concurrency=ns.jobs,
        fail_fast=ns.fail_fast,
        cache_dir=None if ns.no_cache else ".flowforge-cache",
        listeners=[ConsoleReporter()],
    )
    if ns.mermaid:
        print(flow.to_mermaid(result))
    return 0 if result.ok else 1


if __name__ == "__main__":
    raise SystemExit(main())
