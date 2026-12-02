"""Opt-in phase profiler (needs the `profile` extra): set RDW_PROFILE=<file> to append one JSON line
per phase, with its wall time and the peak working set of the process while it ran. Without
RDW_PROFILE, phase() does nothing."""

from __future__ import annotations

import json
import os
import threading
import time
from contextlib import contextmanager

_PATH = os.environ.get("RDW_PROFILE")
_stack: list[dict] = []
_ctx: dict = {}

if _PATH:
    import psutil

    _proc = psutil.Process()

    def _sample() -> None:
        while True:
            rss = _proc.memory_info().rss
            for p in list(_stack):
                if rss > p["peak"]:
                    p["peak"] = rss
            time.sleep(0.25)

    threading.Thread(target=_sample, daemon=True).start()


def context(**kw) -> None:
    """Fields added to every following line (e.g. the source id)."""
    _ctx.update(kw)


@contextmanager
def phase(name: str, **kw):
    if not _PATH:
        yield
        return
    p = {"name": (_stack[-1]["name"] + "/" if _stack else "") + name, "peak": 0}
    rss0 = _proc.memory_info().rss
    p["peak"] = rss0
    _stack.append(p)
    t0 = time.perf_counter()
    try:
        yield
    finally:
        dt = time.perf_counter() - t0
        _stack.remove(p)
        for q in _stack:
            q["peak"] = max(q["peak"], p["peak"])
        line = {**_ctx, "phase": p["name"], "s": round(dt, 2), "peak_gib": round(p["peak"] / 2**30, 2), **kw}
        with open(_PATH, "a", encoding="utf-8") as f:
            f.write(json.dumps(line) + "\n")
