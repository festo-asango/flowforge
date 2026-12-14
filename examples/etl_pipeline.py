"""A realistic-looking ETL pipeline that runs entirely offline.

flowforge list  examples/etl_pipeline.py:flow
flowforge run   examples/etl_pipeline.py:flow -p days=14 -j 4
flowforge graph examples/etl_pipeline.py:flow
"""

from __future__ import annotations

import asyncio
import random
import statistics

from flowforge import Flow

flow = Flow("weather-etl", "Fetch, clean and aggregate sensor readings")

STATIONS = ["nairobi", "mombasa", "kisumu", "nakuru", "eldoret"]
_attempts: dict[str, int] = {}


@flow.task
def stations():
    """List the weather stations to ingest."""
    return STATIONS


@flow.task(map_over="stations", retries=3, retry_delay=0.05, timeout=2)
async def fetch(stations, days=7):
    """Download raw readings for one station (simulated network call)."""
    rng = random.Random(stations)
    await asyncio.sleep(rng.uniform(0.05, 0.2))
    _attempts[stations] = _attempts.get(stations, 0) + 1
    if stations == "kisumu" and _attempts[stations] == 1:  # flaky upstream, once
        raise ConnectionError(f"{stations}: upstream timeout")
    base = {"nairobi": 19, "mombasa": 28, "kisumu": 24, "nakuru": 18, "eldoret": 16}[stations]
    return {
        "station": stations,
        "temps": [round(base + rng.gauss(0, 2.5), 1) for _ in range(days * 24)],
    }


@flow.task
def clean(fetch):
    """Drop physically implausible readings."""
    return [{**r, "temps": [t for t in r["temps"] if -10 < t < 50]} for r in fetch]


@flow.task(cache=True)
def stats(clean):
    """Per-station summary statistics."""
    return {
        r["station"]: {
            "mean": round(statistics.fmean(r["temps"]), 2),
            "stdev": round(statistics.stdev(r["temps"]), 2),
            "max": max(r["temps"]),
        }
        for r in clean
    }


@flow.task
def anomalies(clean):
    """Readings more than 3 standard deviations from the station mean."""
    out = {}
    for r in clean:
        mu, sd = statistics.fmean(r["temps"]), statistics.stdev(r["temps"])
        out[r["station"]] = sum(abs(t - mu) > 3 * sd for t in r["temps"])
    return out


@flow.task
def report(stats, anomalies):
    """Render a plain-text report."""
    lines = [f"{'station':<10} {'mean':>6} {'stdev':>6} {'max':>6} {'anomalies':>10}"]
    for name, s in sorted(stats.items(), key=lambda kv: -kv[1]["mean"]):
        lines.append(
            f"{name:<10} {s['mean']:>6} {s['stdev']:>6} {s['max']:>6} {anomalies[name]:>10}"
        )
    text = "\n".join(lines)
    print("\n" + text)
    return text


if __name__ == "__main__":
    flow.run({"days": 7})
