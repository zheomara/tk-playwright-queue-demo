"""Thread-safe desktop UI event queue and single-lane Playwright worker demo."""

from .event_queue import DrainStats, UIEventDispatcher
from .playwright_lane import (
    HAS_PLAYWRIGHT,
    LocalDemoServer,
    PlaywrightLane,
    PlaywrightSession,
    loopback_get,
)

__all__ = [
    "DrainStats",
    "UIEventDispatcher",
    "PlaywrightLane",
    "LocalDemoServer",
    "PlaywrightSession",
    "HAS_PLAYWRIGHT",
    "loopback_get",
]
