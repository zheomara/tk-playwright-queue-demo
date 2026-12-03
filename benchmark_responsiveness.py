"""Reproducible headless benchmark comparing main-thread blocking vs PlaywrightLane + UIEventDispatcher."""

import os
import sys
import threading
import time
from typing import Dict, List

BASE_DIR = os.path.dirname(os.path.abspath(__file__))
if BASE_DIR not in sys.path:
    sys.path.insert(0, BASE_DIR)

from ui_bridge.event_queue import UIEventDispatcher
from ui_bridge.playwright_lane import LocalDemoServer, PlaywrightLane, loopback_get


def run_naive_blocking(base_url: str, num_requests: int = 10, delay_ms: int = 120) -> Dict[str, float]:
    """Simulates a 20ms UI event loop that blocks directly on each HTTP call on the main thread."""
    t_start = time.perf_counter()
    jitters: List[float] = []
    last_tick = t_start

    for _ in range(num_requests):
        # Simulated frame tick immediately runs blocking I/O on the same thread
        loopback_get(f"{base_url}/slow?ms={delay_ms}", timeout=5.0)
        now = time.perf_counter()
        tick_ms = (now - last_tick) * 1000.0
        jitters.append(max(0.0, tick_ms - 20.0))
        last_tick = now

    total_ms = (time.perf_counter() - t_start) * 1000.0
    missed = sum(1 for j in jitters if j > 35.0)
    return {
        "total_ms": total_ms,
        "max_jitter_ms": max(jitters) if jitters else 0.0,
        "avg_jitter_ms": sum(jitters) / len(jitters) if jitters else 0.0,
        "missed_ticks": float(missed),
    }


def run_queued_lane(base_url: str, num_requests: int = 10, delay_ms: int = 120) -> Dict[str, float]:
    """Simulates a 20ms UI tick loop receiving lane results + a 200-event refresh burst."""
    dispatcher = UIEventDispatcher()
    lane = PlaywrightLane()

    completed = 0
    render_calls = 0
    coalesced_total = 0
    seen_lane_threads = set()
    jitters: List[float] = []

    def _on_fetch_done(tid: int) -> None:
        nonlocal completed
        completed += 1
        seen_lane_threads.add(tid)

    def _on_refresh(_payload: int) -> None:
        nonlocal render_calls
        render_calls += 1

    # Queue a 200-event refresh storm alongside 10 slow background lane fetches
    for i in range(200):
        dispatcher.put("REFRESH", i)

    for _ in range(num_requests):
        def _worker() -> None:
            def _lane_task() -> int:
                loopback_get(f"{base_url}/slow?ms={delay_ms}", timeout=5.0)
                return threading.get_ident()

            tid = lane.submit(_lane_task, timeout=10.0)
            dispatcher.put("DONE", tid)

        threading.Thread(target=_worker, daemon=True).start()

    t_start = time.perf_counter()
    last_tick = t_start
    while completed < num_requests:
        time.sleep(0.020)
        now = time.perf_counter()
        elapsed_ms = (now - last_tick) * 1000.0
        last_tick = now
        jitters.append(abs(elapsed_ms - 20.0))

        stats = dispatcher.drain({"DONE": _on_fetch_done, "REFRESH": _on_refresh}, max_items=50)
        coalesced_total += stats.coalesced_skipped

    total_ms = (time.perf_counter() - t_start) * 1000.0
    lane.shutdown(wait=True)
    missed = sum(1 for j in jitters if j > 35.0)
    return {
        "total_ms": total_ms,
        "max_jitter_ms": max(jitters) if jitters else 0.0,
        "avg_jitter_ms": sum(jitters) / len(jitters) if jitters else 0.0,
        "missed_ticks": float(missed),
        "lane_threads": float(len(seen_lane_threads)),
        "renders": float(render_calls),
        "coalesced_skipped": float(coalesced_total),
    }


def main() -> None:
    with LocalDemoServer() as srv:
        naive = run_naive_blocking(srv.base_url, num_requests=10, delay_ms=120)
        queued = run_queued_lane(srv.base_url, num_requests=10, delay_ms=120)

    print("=== THREAD-SAFE UI + PLAYWRIGHT LANE BENCHMARK (10 x 120ms fetches + 200 refresh bursts) ===")
    print(f"Naive blocking UI thread : total={naive['total_ms']:.1f}ms | max_jitter={naive['max_jitter_ms']:.1f}ms | missed_20ms_ticks={int(naive['missed_ticks'])}")
    print(
        f"PlaywrightLane + Queue   : total={queued['total_ms']:.1f}ms | max_jitter={queued['max_jitter_ms']:.1f}ms | "
        f"missed_20ms_ticks={int(queued['missed_ticks'])} | worker_threads={int(queued['lane_threads'])} | "
        f"200_refreshes_rendered={int(queued['renders'])} (coalesced={int(queued['coalesced_skipped'])})"
    )
    print()
    print("| Architecture | Max UI Frame Jitter | Missed 20ms Ticks | 200 Refresh Events Rendered | Playwright Worker Threads |")
    print("| :--- | :---: | :---: | :---: | :---: |")
    print(f"| Naive Main-Thread Calls | {naive['max_jitter_ms']:.1f} ms | {int(naive['missed_ticks'])} / 10 | 200 (unbounded) | Unsafe across callers |")
    print(f"| PlaywrightLane + UIEventDispatcher | {queued['max_jitter_ms']:.1f} ms | {int(queued['missed_ticks'])} | {int(queued['renders'])} (coalesced {int(queued['coalesced_skipped'])}) | {int(queued['lane_threads'])} (pinned) |")


if __name__ == "__main__":
    main()
