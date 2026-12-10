"""Systemd sd_notify, cgroup/FD/GC telemetry, malloc_trim, and non-blocking logging helpers."""

from __future__ import annotations

import asyncio
import ctypes
import gc
import logging
import logging.handlers
import os
import queue
import socket
import time
from pathlib import Path

logger = logging.getLogger(__name__)

_gc_pause_started: float | None = None
_gc_pause_max_ms: float = 0.0
_gc_hook_installed: bool = False
_gc_frozen: bool = False


def sd_notify(state: str) -> bool:
    """Send a notification datagram to systemd's $NOTIFY_SOCKET; no-op outside systemd."""
    addr = os.environ.get("NOTIFY_SOCKET")
    if not addr:
        return False
    if addr.startswith("@"):
        addr = "\0" + addr[1:]
    try:
        with socket.socket(socket.AF_UNIX, socket.SOCK_DGRAM) as sock:
            sock.setblocking(False)
            sock.sendto(state.encode("utf-8"), addr)
        return True
    except OSError:
        return False


async def watchdog_loop(stop_event: asyncio.Event | None = None, *, interval_s: float = 15.0) -> None:
    """Emit WATCHDOG=1 strictly from the asyncio event loop so loop deadlocks trip systemd."""
    loop = asyncio.get_running_loop()
    next_tick = loop.time()
    while stop_event is None or not stop_event.is_set():
        sd_notify("WATCHDOG=1")
        next_tick += interval_s
        sleep_s = max(0.5, next_tick - loop.time())
        if stop_event is None:
            await asyncio.sleep(sleep_s)
        else:
            try:
                await asyncio.wait_for(stop_event.wait(), timeout=sleep_s)
                return
            except TimeoutError:
                pass


def read_fd_count() -> int | None:
    try:
        return len(os.listdir("/proc/self/fd"))
    except OSError:
        return None


def read_cgroup_memory_events() -> dict[str, int]:
    """Read cgroup v2 memory.events counters (high/max/oom/oom_kill) if available."""
    try:
        cg_line = Path("/proc/self/cgroup").read_text().strip().splitlines()[0]
        rel = cg_line.split("::", 1)[1] if "::" in cg_line else ""
        events_path = Path("/sys/fs/cgroup" + rel) / "memory.events"
        if not events_path.is_file():
            return {}
        out: dict[str, int] = {}
        for line in events_path.read_text().splitlines():
            parts = line.split()
            if len(parts) == 2 and parts[0] in {"high", "max", "oom", "oom_kill"}:
                out[parts[0]] = int(parts[1])
        return out
    except (OSError, IndexError, ValueError):
        return {}


def malloc_trim() -> None:
    """Return free glibc heap arenas back to the OS."""
    try:
        libc = ctypes.CDLL("libc.so.6")
        libc.malloc_trim(0)
    except OSError:
        pass


def _gc_callback(phase: str, _info: dict) -> None:
    global _gc_pause_started, _gc_pause_max_ms
    if phase == "start":
        _gc_pause_started = time.perf_counter()
    elif phase == "stop" and _gc_pause_started is not None:
        elapsed_ms = (time.perf_counter() - _gc_pause_started) * 1000.0
        _gc_pause_started = None
        if elapsed_ms > _gc_pause_max_ms:
            _gc_pause_max_ms = round(elapsed_ms, 2)


def install_gc_pause_tracker() -> None:
    global _gc_hook_installed
    if not _gc_hook_installed:
        gc.callbacks.append(_gc_callback)
        _gc_hook_installed = True


def gc_pause_max_ms(*, reset: bool = False) -> float:
    global _gc_pause_max_ms
    value = _gc_pause_max_ms
    if reset:
        _gc_pause_max_ms = 0.0
    return value


def freeze_warm_objects(*, threshold0: int = 50_000) -> bool:
    """Freeze long-lived warmup allocations and raise gen0 threshold once."""
    global _gc_frozen
    if _gc_frozen:
        return False
    _gc_frozen = True
    gc.collect(2)
    gc.freeze()
    _, gen1, gen2 = gc.get_threshold()
    gc.set_threshold(threshold0, gen1, gen2)
    return True


def setup_nonblocking_logging(level_name: str) -> logging.handlers.QueueListener:
    """Route root logging through QueueHandler -> background QueueListener off the event loop."""
    level = getattr(logging, level_name.upper(), logging.INFO)
    stream_handler = logging.StreamHandler()
    stream_handler.setFormatter(logging.Formatter("%(levelname)s:%(name)s:%(message)s"))
    log_queue: queue.SimpleQueue[logging.LogRecord] = queue.SimpleQueue()
    queue_handler = logging.handlers.QueueHandler(log_queue)
    root = logging.getLogger()
    root.handlers.clear()
    root.setLevel(level)
    root.addHandler(queue_handler)
    listener = logging.handlers.QueueListener(log_queue, stream_handler, respect_handler_level=False)
    listener.start()
    return listener
