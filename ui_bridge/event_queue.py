"""Main-thread UI event dispatcher with bounded draining, coalescing, and fault isolation."""

from dataclasses import dataclass
from functools import partial
import queue
import threading
from typing import AbstractSet, Any, Callable, Dict, List, Mapping, Optional, Tuple


@dataclass
class DrainStats:
    """Summary counters produced by a single UI queue drain tick."""

    processed: int = 0
    coalesced_skipped: int = 0
    errors: int = 0


class UIEventDispatcher:
    """Thread-safe queue marshaling background worker results onto a UI main thread."""

    def __init__(
        self,
        main_thread_id: Optional[int] = None,
        on_error: Optional[Callable[[str, Exception], None]] = None,
    ) -> None:
        self._main_thread_id: int = (
            main_thread_id if main_thread_id is not None else threading.get_ident()
        )
        self._queue: queue.Queue[Tuple[str, Any]] = queue.Queue()
        self._on_error = on_error

    @property
    def main_thread_id(self) -> int:
        return self._main_thread_id

    def is_main_thread(self) -> bool:
        return threading.get_ident() == self._main_thread_id

    def pending_count(self) -> int:
        return self._queue.qsize()

    def put(self, event_type: str, payload: Any = None) -> None:
        self._queue.put((event_type, payload))

    def run_on_main(self, fn: Callable[..., Any], *args: Any, **kwargs: Any) -> None:
        """Schedules a callable to run on the main thread during the next drain."""
        call = partial(fn, *args, **kwargs) if (args or kwargs) else fn
        self.put("RUN_ON_MAIN", call)

    def marshal(self, fn: Callable[..., Any], *args: Any, **kwargs: Any) -> Any:
        """Executes `fn` immediately on the main thread, or queues it when called from a worker."""
        if self.is_main_thread():
            return fn(*args, **kwargs)
        self.run_on_main(fn, *args, **kwargs)
        return None

    def _dispatch_one(
        self,
        event_type: str,
        payload: Any,
        handlers: Mapping[str, Callable[[Any], None]],
        stats: DrainStats,
    ) -> None:
        try:
            handler = handlers.get(event_type)
            if handler is not None:
                handler(payload)
            elif event_type == "RUN_ON_MAIN" and callable(payload):
                payload()
        except Exception as exc:
            stats.errors += 1
            if self._on_error is not None:
                try:
                    self._on_error(event_type, exc)
                except Exception:
                    pass

    def drain(
        self,
        handlers: Mapping[str, Callable[[Any], None]],
        max_items: int = 50,
        coalesce_events: AbstractSet[str] = frozenset({"REFRESH"}),
    ) -> DrainStats:
        """
        Drains queued events strictly on the main thread.

        - Non-coalesced events execute FIFO up to `max_items` work units per tick.
        - Duplicate events listed in `coalesce_events` collapse into a single final
          dispatch per key holding the latest payload seen in the scan window.
        """
        if not self.is_main_thread():
            raise RuntimeError("UIEventDispatcher.drain() must be called from the main UI thread.")
        if max_items <= 0:
            return DrainStats()

        stats = DrainStats()
        work_units = 0
        scans = 0
        max_scans = max(max_items * 10, max_items)
        fifo_batch: List[Tuple[str, Any]] = []
        coalesced_latest: Dict[str, Any] = {}
        coalesced_order: List[str] = []

        while work_units < max_items and scans < max_scans:
            try:
                event_type, payload = self._queue.get_nowait()
            except queue.Empty:
                break

            scans += 1
            try:
                if event_type in coalesce_events:
                    if event_type in coalesced_latest:
                        stats.coalesced_skipped += 1
                    else:
                        coalesced_order.append(event_type)
                        work_units += 1
                    coalesced_latest[event_type] = payload
                else:
                    fifo_batch.append((event_type, payload))
                    work_units += 1
            finally:
                self._queue.task_done()

        for event_type, payload in fifo_batch:
            stats.processed += 1
            self._dispatch_one(event_type, payload, handlers, stats)

        for event_type in coalesced_order:
            stats.processed += 1
            self._dispatch_one(event_type, coalesced_latest[event_type], handlers, stats)

        return stats
