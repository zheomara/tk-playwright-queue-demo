"""Single-thread Playwright execution lane with timeout self-healing and local HTTP test server."""

from concurrent.futures import ThreadPoolExecutor, TimeoutError as FuturesTimeoutError
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import importlib.util
import json
import threading
import time
from typing import Any, Callable, Dict, Optional, Tuple, TypeVar
import urllib.parse
import urllib.request

T = TypeVar("T")

HAS_PLAYWRIGHT: bool = importlib.util.find_spec("playwright") is not None

# Always bypass HTTP_PROXY / HTTPS_PROXY for 127.0.0.1 loopback traffic.
_LOOPBACK_OPENER = urllib.request.build_opener(urllib.request.ProxyHandler({}))


def loopback_get(url: str, timeout: float = 5.0) -> Tuple[int, bytes]:
    """Performs an HTTP GET against a loopback URL without passing through system proxies."""
    req = urllib.request.Request(url, headers={"User-Agent": "TkPlaywrightQueueDemo/1.0"})
    with _LOOPBACK_OPENER.open(req, timeout=timeout) as resp:
        return int(resp.status), resp.read()


class _DemoRequestHandler(BaseHTTPRequestHandler):
    """Minimal deterministic HTTP endpoints for local UI and concurrency testing."""

    def do_GET(self) -> None:
        parsed = urllib.parse.urlparse(self.path)
        self.server.request_count += 1  # type: ignore[attr-defined]
        req_num = self.server.request_count  # type: ignore[attr-defined]

        if parsed.path == "/status":
            body = json.dumps({"ok": True, "requests": req_num, "server": "LocalDemoServer"}).encode("utf-8")
            self._send(200, "application/json", body)
            return

        if parsed.path == "/slow":
            qs = urllib.parse.parse_qs(parsed.query)
            try:
                raw_ms = int((qs.get("ms") or ["150"])[0])
            except (TypeError, ValueError):
                raw_ms = 150
            delay_ms = max(0, min(5000, raw_ms))
            time.sleep(delay_ms / 1000.0)
            body = json.dumps({"ok": True, "slept_ms": delay_ms, "requests": req_num}).encode("utf-8")
            self._send(200, "application/json", body)
            return

        html = (
            "<!doctype html><html><head><title>Tkinter + Playwright Local Demo</title></head>"
            "<body><h1>Local Demo Ready</h1><p>Thread-safe background worker target.</p></body></html>"
        ).encode("utf-8")
        self._send(200, "text/html; charset=utf-8", html)

    def _send(self, code: int, content_type: str, body: bytes) -> None:
        self.send_response(code)
        self.send_header("Content-Type", content_type)
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Cache-Control", "no-store")
        self.end_headers()
        self.wfile.write(body)

    def log_message(self, format: str, *args: Any) -> None:
        return


class _ThreadingDemoHTTPServer(ThreadingHTTPServer):
    daemon_threads = True
    allow_reuse_address = True

    def __init__(self, server_address: Tuple[str, int], handler_cls: type[BaseHTTPRequestHandler]):
        self.request_count = 0
        super().__init__(server_address, handler_cls)


class LocalDemoServer:
    """In-process loopback HTTP test server bound to an ephemeral port on 127.0.0.1."""

    def __init__(self, host: str = "127.0.0.1", port: int = 0) -> None:
        self._host = host
        self._requested_port = port
        self._httpd: Optional[_ThreadingDemoHTTPServer] = None
        self._thread: Optional[threading.Thread] = None

    @property
    def port(self) -> int:
        if self._httpd is None:
            return self._requested_port
        return int(self._httpd.server_address[1])

    @property
    def base_url(self) -> str:
        return f"http://{self._host}:{self.port}"

    def start(self) -> "LocalDemoServer":
        if self._httpd is not None:
            return self
        self._httpd = _ThreadingDemoHTTPServer((self._host, self._requested_port), _DemoRequestHandler)
        self._thread = threading.Thread(target=self._httpd.serve_forever, daemon=True, name="local_demo_http")
        self._thread.start()
        return self

    def stop(self) -> None:
        httpd = self._httpd
        self._httpd = None
        if httpd is not None:
            try:
                httpd.shutdown()
            except Exception:
                pass
            try:
                httpd.server_close()
            except Exception:
                pass
        if self._thread is not None:
            self._thread.join(timeout=2.0)
            self._thread = None

    def __enter__(self) -> "LocalDemoServer":
        return self.start()

    def __exit__(self, *args: Any) -> None:
        self.stop()


class PlaywrightLane:
    """
    Serializes all Playwright sync_api operations onto a single dedicated worker thread.

    Why: Playwright's sync API binds greenlets to the exact OS thread that started them.
    Calling browser objects across arbitrary UI or timer threads triggers greenlet errors,
    while running them on the Tkinter main thread freezes the event loop.
    """

    def __init__(self, on_timeout: Optional[Callable[[], None]] = None) -> None:
        self._on_timeout = on_timeout
        self._exec_lock = threading.Lock()
        self._executor = ThreadPoolExecutor(max_workers=1, thread_name_prefix="pw_lane")
        self._worker_thread_id: Optional[int] = None
        self._closed = False

    def is_lane_thread(self) -> bool:
        return self._worker_thread_id is not None and threading.get_ident() == self._worker_thread_id

    def _entry(self, fn: Callable[..., T], args: Tuple[Any, ...], kwargs: Dict[str, Any]) -> T:
        self._worker_thread_id = threading.get_ident()
        return fn(*args, **kwargs)

    def submit(self, fn: Callable[..., T], *args: Any, timeout: float = 30.0, **kwargs: Any) -> T:
        """Runs `fn(*args, **kwargs)` strictly on the single Playwright lane thread."""
        if self.is_lane_thread():
            return fn(*args, **kwargs)

        with self._exec_lock:
            if self._closed:
                raise RuntimeError("PlaywrightLane has been shut down.")
            executor = self._executor
            future = executor.submit(self._entry, fn, args, kwargs)

        try:
            return future.result(timeout=timeout)
        except (FuturesTimeoutError, TimeoutError) as exc:
            # Replace a wedged worker pool so subsequent operations recover cleanly.
            with self._exec_lock:
                old_executor = None
                if not self._closed and self._executor is executor:
                    old_executor = self._executor
                    self._executor = ThreadPoolExecutor(max_workers=1, thread_name_prefix="pw_lane")
                    self._worker_thread_id = None
            if old_executor is not None:
                try:
                    old_executor.shutdown(wait=False, cancel_futures=True)
                except Exception:
                    pass
                if self._on_timeout is not None:
                    try:
                        self._on_timeout()
                    except Exception:
                        pass
            raise TimeoutError(f"Playwright lane operation timed out after {timeout}s") from exc

    def shutdown(self, wait: bool = False) -> None:
        with self._exec_lock:
            self._closed = True
            executor = self._executor
            self._worker_thread_id = None
        executor.shutdown(wait=wait, cancel_futures=True)


class PlaywrightSession:
    """
    Optional live Playwright sync_api controller pinned strictly to a PlaywrightLane.

    Demonstrates lazy import and single-thread greenlet affinity without importing
    Playwright until `open()` is actually called.
    """

    def __init__(self, lane: PlaywrightLane, headless: bool = True) -> None:
        self._lane = lane
        self._headless = headless
        self._pw = None
        self._browser = None
        self._page = None

    def open(self) -> bool:
        def _open_impl() -> bool:
            if self._page is not None:
                return True
            from playwright.sync_api import sync_playwright

            self._pw = sync_playwright().start()
            self._browser = self._pw.chromium.launch(headless=self._headless)
            self._page = self._browser.new_page()
            return True

        return self._lane.submit(_open_impl, timeout=30.0)

    def fetch_title(self, url: str) -> str:
        def _fetch_impl() -> str:
            if self._page is None:
                raise RuntimeError("PlaywrightSession is not open.")
            self._page.goto(url, wait_until="domcontentloaded", timeout=15000)
            return str(self._page.title())

        return self._lane.submit(_fetch_impl, timeout=20.0)

    def close(self) -> None:
        def _close_impl() -> None:
            for obj, method in ((self._browser, "close"), (self._pw, "stop")):
                if obj is not None:
                    try:
                        getattr(obj, method)()
                    except Exception:
                        pass
            self._page = None
            self._browser = None
            self._pw = None

        if not self._lane._closed:
            try:
                self._lane.submit(_close_impl, timeout=5.0)
            except Exception:
                pass
