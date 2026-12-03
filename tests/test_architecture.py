"""Unit and integration tests for UIEventDispatcher, PlaywrightLane, and LocalDemoServer."""

import json
import os
import sys
import threading
import time
import unittest

BASE_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if BASE_DIR not in sys.path:
    sys.path.insert(0, BASE_DIR)

from ui_bridge.event_queue import UIEventDispatcher
from ui_bridge.playwright_lane import LocalDemoServer, PlaywrightLane, loopback_get


class TestUIQueueAndPlaywrightLane(unittest.TestCase):

    def test_single_thread_worker_affinity_and_reentrancy(self):
        lane = PlaywrightLane()
        try:
            barrier = threading.Barrier(10)
            observed_tids = []
            lock = threading.Lock()

            def _nested_task(idx: int) -> int:
                outer_tid = threading.get_ident()
                # Re-entrant submit from inside the lane must execute inline without deadlocking.
                inner_tid = lane.submit(threading.get_ident, timeout=2.0)
                self.assertEqual(outer_tid, inner_tid)
                return inner_tid

            def _caller(idx: int) -> None:
                barrier.wait(timeout=3.0)
                tid = lane.submit(_nested_task, idx, timeout=5.0)
                with lock:
                    observed_tids.append(tid)

            threads = [threading.Thread(target=_caller, args=(i,)) for i in range(10)]
            for t in threads:
                t.start()
            for t in threads:
                t.join(timeout=5.0)

            self.assertEqual(len(observed_tids), 10)
            self.assertEqual(len(set(observed_tids)), 1)
            self.assertNotEqual(observed_tids[0], threading.get_ident())
        finally:
            lane.shutdown(wait=False)

    def test_timeout_self_healing_recovers_on_fresh_worker(self):
        timeout_events = []
        lane = PlaywrightLane(on_timeout=lambda: timeout_events.append("timeout"))
        release_hung = threading.Event()
        try:
            old_tid = lane.submit(threading.get_ident, timeout=2.0)

            def _hung() -> None:
                release_hung.wait(timeout=5.0)

            with self.assertRaises(TimeoutError):
                lane.submit(_hung, timeout=0.15)

            self.assertEqual(timeout_events, ["timeout"])
            # Subsequent task must run immediately on a new worker thread while old one is unblocked later.
            new_tid = lane.submit(threading.get_ident, timeout=2.0)
            self.assertNotEqual(new_tid, old_tid)
        finally:
            release_hung.set()
            lane.shutdown(wait=False)

    def test_dispatcher_bounds_coalescing_isolation_and_marshaling(self):
        errors_seen = []
        dispatcher = UIEventDispatcher(on_error=lambda et, exc: errors_seen.append((et, str(exc))))

        # 1. Calling drain from a worker thread must fail loudly.
        worker_exc = []
        def _bad_worker_drain() -> None:
            try:
                dispatcher.drain({})
            except Exception as exc:
                worker_exc.append(exc)

        wt = threading.Thread(target=_bad_worker_drain)
        wt.start()
        wt.join(timeout=2.0)
        self.assertEqual(len(worker_exc), 1)
        self.assertIsInstance(worker_exc[0], RuntimeError)

        # 2. Bounded drain caps non-coalesced events per tick at max_items=5.
        for i in range(8):
            dispatcher.put("LOG", i)
        seen_logs = []
        stats_1 = dispatcher.drain({"LOG": seen_logs.append}, max_items=5)
        self.assertEqual(stats_1.processed, 5)
        self.assertEqual(seen_logs, [0, 1, 2, 3, 4])
        stats_2 = dispatcher.drain({"LOG": seen_logs.append}, max_items=5)
        self.assertEqual(stats_2.processed, 3)
        self.assertEqual(seen_logs, list(range(8)))

        # 3. Burst of 200 REFRESH events collapses into 1 render carrying final payload 199.
        for i in range(200):
            dispatcher.put("REFRESH", f"state_{i}")
        rendered_payloads = []
        stats_burst = dispatcher.drain(
            {"REFRESH": rendered_payloads.append},
            max_items=50,
            coalesce_events=frozenset({"REFRESH"}),
        )
        self.assertEqual(stats_burst.processed, 1)
        self.assertEqual(stats_burst.coalesced_skipped, 199)
        self.assertEqual(rendered_payloads, ["state_199"])
        self.assertEqual(dispatcher.pending_count(), 0)

        # 4. Per-event exception isolation and marshal() off-thread vs main-thread routing.
        ok_items = []
        def _boom(_payload) -> None:
            raise ValueError("bad payload")

        dispatcher.put("FAIL", None)
        dispatcher.put("OK", "second")
        stats_err = dispatcher.drain({"FAIL": _boom, "OK": ok_items.append}, max_items=10)
        self.assertEqual(stats_err.processed, 2)
        self.assertEqual(stats_err.errors, 1)
        self.assertEqual(ok_items, ["second"])
        self.assertEqual(errors_seen, [("FAIL", "bad payload")])

        inline_res = dispatcher.marshal(lambda x: x + 1, 41)
        self.assertEqual(inline_res, 42)

        marshaled = []
        mt = threading.Thread(target=lambda: dispatcher.marshal(marshaled.append, threading.get_ident()))
        mt.start()
        mt.join(timeout=2.0)
        dispatcher.drain({}, max_items=10)
        self.assertEqual(len(marshaled), 1)
        self.assertNotEqual(marshaled[0], dispatcher.main_thread_id)

    def test_end_to_end_local_server_with_concurrent_lane_fetches(self):
        lane = PlaywrightLane()
        with LocalDemoServer() as srv:
            results = []
            lock = threading.Lock()

            def _caller(path: str) -> None:
                def _lane_fetch():
                    status, body = loopback_get(f"{srv.base_url}{path}", timeout=5.0)
                    return threading.get_ident(), status, body

                tid, status, body = lane.submit(_lane_fetch, timeout=5.0)
                with lock:
                    results.append((tid, status, body))

            paths = ["/", "/slow?ms=40"] * 4
            threads = [threading.Thread(target=_caller, args=(p,)) for p in paths]
            for t in threads:
                t.start()
            for t in threads:
                t.join(timeout=10.0)

            self.assertEqual(len(results), 8)
            self.assertEqual(len({r[0] for r in results}), 1)
            self.assertTrue(all(r[1] == 200 for r in results))

            status_code, status_body = loopback_get(f"{srv.base_url}/status", timeout=5.0)
            self.assertEqual(status_code, 200)
            payload = json.loads(status_body.decode("utf-8"))
            self.assertTrue(payload["ok"])
            self.assertGreaterEqual(payload["requests"], 8)
        lane.shutdown(wait=True)


if __name__ == "__main__":
    unittest.main()
