"""Interactive Tkinter demo showing jitter-free UI ticks with PlaywrightLane and coalescing."""

import json
import threading
import time
import tkinter as tk
from tkinter import ttk
from typing import Optional

from .event_queue import DrainStats, UIEventDispatcher
from .playwright_lane import LocalDemoServer, PlaywrightLane, loopback_get


class ResponsiveBrowserDockApp(tk.Tk):
    """Lightweight Tkinter UI backed by UIEventDispatcher and PlaywrightLane."""

    TICK_INTERVAL_MS = 50

    def __init__(self) -> None:
        super().__init__()
        self.title("Responsive Python UI — Queue + PlaywrightLane Demo")
        self.geometry("560x440")
        self.minsize(480, 380)

        self.dispatcher = UIEventDispatcher(on_error=self._on_dispatch_error)
        self.lane = PlaywrightLane(
            on_timeout=lambda: self.dispatcher.put("LOG", "[Lane] Timeout detected — recycled worker thread.")
        )
        self.server = LocalDemoServer().start()

        self._closing = False
        self._tick_after_id: Optional[str] = None
        self._last_tick_at = time.perf_counter()
        self._tick_count = 0
        self._max_jitter_ms = 0.0
        self._refresh_render_count = 0

        self._build_ui()
        self.protocol("WM_DELETE_WINDOW", self.on_closing)
        self._tick_after_id = self.after(self.TICK_INTERVAL_MS, self._on_tick)

    def _build_ui(self) -> None:
        pad = {"padx": 10, "pady": 6}

        header = ttk.Frame(self)
        header.pack(fill="x", **pad)
        self.heartbeat_lbl = ttk.Label(
            header,
            text=f"UI Thread #{self.dispatcher.main_thread_id} | Tick 0 | Max Jitter: 0.0 ms",
            font=("Segoe UI", 10, "bold"),
        )
        self.heartbeat_lbl.pack(anchor="w")

        self.refresh_lbl = ttk.Label(
            header,
            text=f"Target Server: {self.server.base_url} | Refreshes rendered: 0",
        )
        self.refresh_lbl.pack(anchor="w", pady=(2, 0))

        btns = ttk.Frame(self)
        btns.pack(fill="x", **pad)
        ttk.Button(btns, text="Fetch /slow?ms=400 in Lane", command=self._trigger_slow_fetch).pack(side="left", padx=(0, 6))
        ttk.Button(btns, text="Run 5 x 150ms Batch", command=self._trigger_batch_fetch).pack(side="left", padx=(0, 6))
        ttk.Button(btns, text="Burst 200 Refresh Events", command=self._trigger_refresh_burst).pack(side="left")

        log_frame = ttk.Frame(self)
        log_frame.pack(fill="both", expand=True, padx=10, pady=(0, 10))
        self.log_box = tk.Text(log_frame, height=16, wrap="word", state="disabled")
        scroll = ttk.Scrollbar(log_frame, orient="vertical", command=self.log_box.yview)
        self.log_box.configure(yscrollcommand=scroll.set)
        self.log_box.pack(side="left", fill="both", expand=True)
        scroll.pack(side="right", fill="y")

        self._append_log(f"Started LocalDemoServer on {self.server.base_url}")
        self._append_log(f"Main UI thread id: {self.dispatcher.main_thread_id}")

    def _append_log(self, msg: str) -> None:
        self.log_box.configure(state="normal")
        self.log_box.insert("end", f"{msg}\n")
        self.log_box.see("end")
        self.log_box.configure(state="disabled")

    def _on_dispatch_error(self, event_type: str, exc: Exception) -> None:
        self._append_log(f"[Dispatcher Error] {event_type}: {exc}")

    def _handle_refresh(self, payload: dict) -> None:
        self._refresh_render_count += 1
        note = payload.get("note", "sync")
        self.refresh_lbl.configure(
            text=f"Target Server: {self.server.base_url} | Refreshes rendered: {self._refresh_render_count} ({note})"
        )

    def _on_tick(self) -> None:
        if self._closing:
            return
        now = time.perf_counter()
        elapsed_ms = (now - self._last_tick_at) * 1000.0
        self._last_tick_at = now
        jitter_ms = abs(elapsed_ms - self.TICK_INTERVAL_MS)
        if self._tick_count > 0:
            self._max_jitter_ms = max(self._max_jitter_ms, jitter_ms)
        self._tick_count += 1

        stats: DrainStats = self.dispatcher.drain(
            {"LOG": self._append_log, "REFRESH": self._handle_refresh},
            max_items=50,
            coalesce_events=frozenset({"REFRESH"}),
        )
        if stats.coalesced_skipped:
            self._append_log(
                f"[Coalesce] Rendered {stats.processed} event(s), collapsed {stats.coalesced_skipped} duplicate refreshes"
            )

        self.heartbeat_lbl.configure(
            text=(
                f"UI Thread #{self.dispatcher.main_thread_id} | "
                f"Tick {self._tick_count} | Max Jitter: {self._max_jitter_ms:.1f} ms"
            )
        )
        self._tick_after_id = self.after(self.TICK_INTERVAL_MS, self._on_tick)

    def _trigger_slow_fetch(self) -> None:
        def _bg() -> None:
            def _lane_work() -> tuple[int, int, str]:
                status, body = loopback_get(f"{self.server.base_url}/slow?ms=400", timeout=5.0)
                return threading.get_ident(), status, json.loads(body.decode("utf-8")).get("slept_ms", 0)

            lane_tid, status, slept_ms = self.lane.submit(_lane_work, timeout=10.0)
            self.dispatcher.put(
                "LOG",
                f"[Lane #{lane_tid}] GET /slow?ms=400 -> HTTP {status} (slept {slept_ms}ms) without blocking UI!",
            )

        threading.Thread(target=_bg, daemon=True).start()

    def _trigger_batch_fetch(self) -> None:
        for i in range(1, 6):
            def _bg(idx: int = i) -> None:
                def _lane_work() -> int:
                    loopback_get(f"{self.server.base_url}/slow?ms=150", timeout=5.0)
                    return threading.get_ident()

                lane_tid = self.lane.submit(_lane_work, timeout=10.0)
                self.dispatcher.put("LOG", f"[Batch {idx}/5] Completed on lane thread #{lane_tid}")
                self.dispatcher.put("REFRESH", {"note": f"batch_{idx}"})

            threading.Thread(target=_bg, daemon=True).start()

    def _trigger_refresh_burst(self) -> None:
        def _spam() -> None:
            for i in range(1, 201):
                self.dispatcher.put("REFRESH", {"note": f"burst_{i}/200"})

        threading.Thread(target=_spam, daemon=True).start()

    def on_closing(self) -> None:
        self._closing = True
        if self._tick_after_id is not None:
            try:
                self.after_cancel(self._tick_after_id)
            except Exception:
                pass
            self._tick_after_id = None
        self.lane.shutdown(wait=False)
        self.server.stop()
        self.destroy()


def main() -> None:
    app = ResponsiveBrowserDockApp()
    app.mainloop()


if __name__ == "__main__":
    main()
