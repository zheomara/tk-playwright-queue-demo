# Responsive Python Desktop UIs with Bounded Queues and a Single-Thread Playwright Lane

A zero-dependency (stdlib-only core) reference architecture and benchmark demonstrating how to keep a Python **Tkinter / CustomTkinter** desktop UI responsive at sub-5ms frame jitter while running **Playwright Sync API** browser automation from multiple background caller threads—without greenlet thread-switching crashes, UI freezes, or wedged executors.

---

## Why This Pattern Exists

Combining a desktop GUI (`tkinter` / `customtkinter`) with browser automation (`playwright.sync_api`) creates two conflicting threading rules:

1. **Tkinter / Tcl is main-thread-only**: Calling `.configure()`, `.insert()`, or scheduling timers directly from background threads causes random crashes (`RuntimeError: main thread is not in main loop` or Tcl heap corruption).
2. **Playwright Sync API is greenlet-pinned**: Browser objects (`Playwright`, `Browser`, `Page`) are bound to the exact OS thread that launched `sync_playwright().start()`. Calling `page` methods across multiple worker threads raises greenlet thread-switching errors, while running them on the main thread freezes the UI.

This demo solves both sides with two small, testable primitives:

- **`PlaywrightLane`** ([playwright_lane.py](ui_bridge/playwright_lane.py)): A mutex-guarded single-worker `ThreadPoolExecutor(max_workers=1)` that tracks `self._worker_thread_id` (so re-entrant calls from inside the lane run inline without deadlocking) and automatically swaps out wedged executors on `TimeoutError`.
- **`UIEventDispatcher`** ([event_queue.py](ui_bridge/event_queue.py)): A thread-safe `queue.Queue` drained strictly on the UI main thread with bounded work per tick (`max_items`), latest-wins event coalescing (`coalesce_events`), per-event exception isolation, and `marshal()` off-thread routing.

```mermaid
flowchart LR
    BG["Background Workers / Timers"] -->|"submit()"| PL["PlaywrightLane (max_workers=1)"]
    PL -->|"Same Worker Thread"| PW["Playwright Sync API / HTTP I/O"]
    PW -->|"put() / run_on_main()"| Q["UIEventDispatcher (queue.Queue)"]
    Q -->|"drain(max_items=50, coalesce)"| UI["Tkinter Main Loop (50ms Tick)"]
```

---

## Repository Structure

```text
tk_playwright_queue_demo/
├── ui_bridge/
│   ├── __init__.py          # Public package exports
│   ├── event_queue.py       # UIEventDispatcher, DrainStats, coalescing & fault isolation
│   ├── playwright_lane.py   # PlaywrightLane, LocalDemoServer, optional PlaywrightSession
│   └── app_demo.py          # Interactive Tkinter desktop app with live 50ms jitter monitor
├── tests/
│   └── test_architecture.py # Thread affinity, re-entrancy, timeout recovery & queue tests
├── benchmark_responsiveness.py
├── .github/workflows/ci.yml # Cross-platform Python 3.10–3.13 CI
├── requirements.txt
├── LICENSE
└── .gitignore
```

---

## Quickstart

Requires **Python 3.10+** (tested on Python 3.14.5). Core library, demo UI, benchmark, and tests use **only the Python standard library**.

```bash
# Run from the repository root:

# 1. Run unit & integration tests
py -u -m unittest discover -s tests -p "test_*.py" -v

# 2. Run reproducible responsiveness benchmark (10 x 120ms fetches + 200 refresh bursts)
py -u benchmark_responsiveness.py

# 3. Launch the interactive Tkinter desktop demo
py -m ui_bridge.app_demo
```

*(On Linux/macOS, substitute `python3` for `py`.)*

---

## Measured Benchmark Results

Observed output from running `py -u benchmark_responsiveness.py` locally against `LocalDemoServer` (10 × `120ms` loopback requests + 200 concurrent `"REFRESH"` bursts under a `20ms` UI ticker):

| Architecture | Total Wall Time | Max UI Frame Jitter | Missed 20ms Ticks | 200 Refresh Events Rendered | Playwright Worker Threads |
| :--- | :---: | :---: | :---: | :---: | :---: |
| Naive Main-Thread Calls | 1417.6 ms | 218.4 ms | 10 / 10 | 200 (unbounded) | Unsafe across callers |
| `PlaywrightLane` + `UIEventDispatcher` | 1251.7 ms | **4.5 ms** | **0** | **1** (coalesced 199) | **1** (pinned) |

---

## Key Edge Cases Handled

- **Re-entrant deadlocks avoided**: If helper code already running inside `PlaywrightLane` calls `lane.submit(...)`, `is_lane_thread()` executes inline instead of queueing onto the single-worker pool and deadlocking against itself.
- **Self-healing timeout recovery**: When a browser/network operation hangs past `timeout`, `PlaywrightLane.submit()` atomically swaps `self._executor` under `self._exec_lock` to a fresh single-worker pool, calls `old_executor.shutdown(wait=False, cancel_futures=True)`, fires `on_timeout`, and raises `TimeoutError`—allowing the next operation to run immediately on a clean thread.
- **Burst protection & fault isolation**: During heavy polling or progress updates, `UIEventDispatcher.drain()` bounds non-coalesced events per frame (`max_items=50`), collapses duplicate `"REFRESH"` events so only the newest payload renders, and catches handler exceptions individually so one bad payload never stalls subsequent UI events or leaks `queue.task_done()`.
- **Loopback proxy bypass**: `loopback_get()` uses an explicit `ProxyHandler({})` opener so local HTTP targets on `127.0.0.1` are unaffected by corporate or sandbox `HTTP_PROXY` settings.

---

## License

MIT — see [LICENSE](LICENSE).
