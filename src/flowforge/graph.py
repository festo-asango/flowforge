"""Directed-acyclic-graph utilities used by :class:`~flowforge.flow.Flow`."""

from __future__ import annotations

from collections import deque
from collections.abc import Iterable, Mapping


class CycleError(ValueError):
    def __init__(self, cycle: list[str]) -> None:
        self.cycle = cycle
        super().__init__("dependency cycle: " + " -> ".join(cycle))


def find_cycle(deps: Mapping[str, Iterable[str]]) -> list[str] | None:
    """Return one cycle as a list of nodes (first == last), or ``None``."""
    WHITE, GREY, BLACK = 0, 1, 2
    color = {n: WHITE for n in deps}
    parent: dict[str, str] = {}
    for root in deps:
        if color[root] != WHITE:
            continue
        stack = [(root, iter(deps[root]))]
        color[root] = GREY
        while stack:
            node, it = stack[-1]
            nxt = next(it, None)
            if nxt is None:
                color[node] = BLACK
                stack.pop()
                continue
            if color.get(nxt, BLACK) == GREY:
                cycle = [nxt, node]
                while cycle[-1] != nxt:
                    cycle.append(parent[cycle[-1]])
                return cycle[::-1]
            if color.get(nxt) == WHITE:
                parent[nxt] = node
                color[nxt] = GREY
                stack.append((nxt, iter(deps[nxt])))
    return None


def topological_levels(deps: Mapping[str, Iterable[str]]) -> list[list[str]]:
    """Kahn's algorithm, grouped into levels that could run in parallel."""
    cycle = find_cycle(deps)
    if cycle:
        raise CycleError(cycle)
    indeg = {n: 0 for n in deps}
    children: dict[str, list[str]] = {n: [] for n in deps}
    for n, ds in deps.items():
        for d in ds:
            indeg[n] += 1
            children[d].append(n)
    level = sorted(n for n, k in indeg.items() if k == 0)
    levels: list[list[str]] = []
    while level:
        levels.append(level)
        nxt = []
        for n in level:
            for c in children[n]:
                indeg[c] -= 1
                if indeg[c] == 0:
                    nxt.append(c)
        level = sorted(nxt)
    return levels


def ancestors(deps: Mapping[str, Iterable[str]], targets: Iterable[str]) -> set[str]:
    """``targets`` plus everything they transitively depend on."""
    seen: set[str] = set()
    queue = deque(targets)
    while queue:
        n = queue.popleft()
        if n in seen:
            continue
        seen.add(n)
        queue.extend(deps[n])
    return seen


def descendants(deps: Mapping[str, Iterable[str]], node: str) -> set[str]:
    children: dict[str, set[str]] = {n: set() for n in deps}
    for n, ds in deps.items():
        for d in ds:
            children[d].add(n)
    out: set[str] = set()
    queue = deque(children[node])
    while queue:
        n = queue.popleft()
        if n not in out:
            out.add(n)
            queue.extend(children[n])
    return out


def to_mermaid(deps: Mapping[str, Iterable[str]], status: Mapping[str, str] | None = None) -> str:
    lines = ["flowchart LR"]
    styles = {
        "success": "fill:#d3f9d8,stroke:#2b8a3e",
        "failed": "fill:#ffe3e3,stroke:#c92a2a",
        "skipped": "fill:#f1f3f5,stroke:#868e96",
        "cached": "fill:#e7f5ff,stroke:#1971c2",
    }
    for n in deps:
        lines.append(f"    {n}[{n}]")
    for n, ds in deps.items():
        for d in ds:
            lines.append(f"    {d} --> {n}")
    for n, s in (status or {}).items():
        if s in styles:
            lines.append(f"    style {n} {styles[s]}")
    return "\n".join(lines)
